##########################
##### WORKFLOW LOGIC #####
##########################

# Step 1: Read input list for list of bespoke vaults whose roles need to be coped over to folder in managed vaults
# Step 2: For each row: call the GET /roleassignments API for bespoke vault in row.
# Step 3: Convert role assignments received in above response to input json format accepted by POST ​/roleassignments​/list
# Step 4: Use POST ​/roleassignments​/list for each corresponding fodler/managed vault pair to replicate role assignments
# Step 5: Use the 'instanceId' created for previous step to check if orchestration was complete. If user(s) are highlighted as invalid (disbaled) then remove roles corresponding to those users and retry previous step. This will have to be repeated for number of invalid users
# Step 6: Write output data to output file at specified location



import datetime, json, logging, pandas, queue, requests, time, threading, urllib3, sys, hashlib, unicodedata

append_time = datetime.datetime.now().strftime("%d%b%Y_%H%M%S")
logging.basicConfig(filename=str("log"+append_time+".out"), format='%(asctime)s - %(levelname)s - %(message)s', datefmt='%m/%d/%Y %I:%M:%S %p', level=logging.DEBUG)


#########################################
##### USER INPUT AND VARIABLE SETUP #####
#########################################

access_token = input("Enter valid access token with permissions to create managed vaults secrets: ") or sys.argv[1] # First argument sys.argv[0] is always the script name, passed arguments start from index 1
salt_secret_name = input("Enter the azure secret name where the salt is stored: ") or sys.argv[2]
input_file_path = input("OPTIONAL - Enter filepath to input file (absolute); DEFAULT - 'master_input_vaults_to_folder_roles_copy.csv' in the same location as script: ") or sys.argv[3]
output_file_path = input("OPTIONAL - Enter filepath to save output (absolute); DEFAULT - 'validated_secrets_[timestamp].csv' in the same location as script: ") or "validated_secrets_"+append_time+".csv"
environment = input("OPTIONAL - Enter environment (-qa, -stg, -dev); DEFAULT - "" for production: ") or sys.argv[4]
number_of_threads = input("OPTIONAL - Enter number of simultaneous threads to run; DEFAULT - 5: ") or sys.argv[5]

number_of_threads = int(number_of_threads)

headers = {'authorization' : 'Bearer {}'.format(access_token), 'content-type' : 'application/json'}

# read secret value api endpoint
copy_secret_value_endpoint = "https://xyz{}.xyz.com/api/secretvalue?secretName=".format(environment)

# Columns in output data
output_data_columns = ["In_Managed_Vault_AKVault_Name", "In_Managed_Vault_Vault_Display_Name", "In_Managed_Vault_Folder_Name", 
                       "In_Managed_Vault_Azure_Secret_Name", "In_Managed_Vault_Account_Name", "In_Managed_Vault_System_Name", "In_Managed_Vault_System_Type_ID",
                       "In_Managed_Vault_Secret_Expiry_Date", "In_Managed_Vault_Secret_Last_Set_Time", "In_Managed_Vault_Secret_Last_Set_by", 
                       "In_Managed_Vault_Secret_Updated_Time", "In_Managed_Vault_Secret_Updated_by", "In_Managed_Vault_Secret_Created_Time", "In_Managed_Vault_Secret_Created_by",	
                       
                       "In_Bespoke_or_Parking_Vault_AKVault_Name", "In_Bespoke_or_Parking_Vault_Vault_Display_Name", "In_Bespoke_or_Parking_Vault_Folder_Name", 
                       "In_Bespoke_or_Parking_Vault_Azure_Secret_Name", "In_Bespoke_or_Parking_Vault_Account_Name", "In_Bespoke_or_Parking_Vault_System_Name", "In_Bespoke_or_Parking_Vault_System_Type_ID", 
                       "In_Bespoke_or_Parking_Vault_Secret_Expiry_Date", "In_Bespoke_or_Parking_Vault_Secret_Last_Set_Time", "In_Bespoke_or_Parking_Vault_Secret_Last_Set_by", 
                       "In_Bespoke_or_Parking_Vault_Secret_Updated_Time", "In_Bespoke_or_Parking_Vault_Secret_Updated_by", "In_Bespoke_or_Parking_Vault_Secret_Created_Time", "In_Bespoke_or_Parking_Vault_Secret_Created_by",
                       
                       "Comparison_Result", "In_Bespoke_or_Parking_Vault_Hash", "In_Managed_Vault_Hash", "Value_Check", "Hash_Check", "Expiry_check"
                       ]

# input data
all_secrets_to_validate = pandas.read_csv(input_file_path, sep='`', header=0, keep_default_na=False)

# Final Dump dataframe
all_validated_secrets = pandas.DataFrame(columns = output_data_columns)

# Setup output file
all_validated_secrets.to_csv(output_file_path, sep='`', index=False)

# Counter to show current progress
total_processed = 0

# Thread-safe queue declaration
shared_queue = queue.Queue(maxsize=0)

urllib3.disable_warnings() # To suppress unverified https request warning


#################################
##### FUNCTION DECLARATIONS #####
#################################


# Read secret value of secret with given name
def get_secret_value(secret_name):
    
    try:
        logging.info('Secret Name: %s',secret_name)
        response = requests.get(copy_secret_value_endpoint+secret_name, headers=headers, verify=False)
        
        # Orchestration started successfully
        if response.status_code==200:
            return response.json()['value']
        
        else:
            return "-1 Error while reading secret value"+secret_name+" "+str(response.status_code)+" "+str(response.content)
        
    except Exception as e:
        return "-1 Exception while reading secret value"+secret_name+" "+str(e)


# Get hash for given values
def salted_hash(value):
    global salt
    normalized = unicodedata.normalize('NFC', value)
    combined = salt + "\x00" + normalized
    salted_hash = hashlib.sha256(combined.encode('utf-8')).hexdigest()
    return salted_hash


# Update vault results to final dump
def thread_safe_appender(current_secret_status):
    global all_validated_secrets, thread_lock
    
    # Acquire tread lock to write to global dataframe/output file
    thread_lock.acquire()
    if not all_validated_secrets.empty and not all_validated_secrets.isna().all().all():
        all_validated_secrets = pandas.concat([all_validated_secrets, current_secret_status], ignore_index=True)
    else:
        all_validated_secrets = current_secret_status.copy()
    
    if len(all_validated_secrets.index) >= 50:  
        try:
            all_validated_secrets.to_csv(output_file_path, sep='`', index=False, header=False, mode='a')
            # save_to_csv(all_vault_secrets)
            all_validated_secrets = all_validated_secrets[0:0]
        except Exception as e:
            logging.error('thread_safe_appender: Error while saving to file: %s',e)
            logging.error('thread_safe_appender: DF - %s',all_validated_secrets.to_string())
            logging.error('thread_safe_appender: List of failed writes: %s',all_validated_secrets.to_string())
            all_validated_secrets = all_validated_secrets[0:0]
    thread_lock.release()


# Function to show a visual progress bar
def update_progress(progress, message):
    print('\r[ {0}{1} ] {2}% {3}'.format('#' * int(progress/2), ' ' * int(50 - progress/2), progress, message),end="")


# Caller function which will be multi-threaded
def worker_thread():
    while not shared_queue.empty():
        try:

            # Get secret pair from queue
            current_secret = shared_queue.get()

            # Increment counter in thread safe manner
            global total_processed
            thread_lock.acquire()
            total_processed += 1
            thread_lock.release()

            # Update Progress bar
            update_progress( int((total_processed / number_of_secrets_to_validate)*100) , "secrets validated: "+str(total_processed)+"          " )
            logging.info('Processing secret: %s',current_secret)

            current_secret_validation_status = pandas.DataFrame(columns = output_data_columns)
            setup_row = {col: current_secret.get(col, "") for col in current_secret_validation_status.columns}
            current_secret_validation_status = pandas.DataFrame([setup_row])

            # get both secrets' value
            prefixed_vault_secret_value = get_secret_value(current_secret['In_Bespoke_or_Parking_Vault_Azure_Secret_Name'])
            managed_vault_secret_value = get_secret_value(current_secret['In_Managed_Vault_Azure_Secret_Name'])

            if prefixed_vault_secret_value.startswith("-1 E") or managed_vault_secret_value.startswith("-1 E"):
                
                if prefixed_vault_secret_value.startswith("-1 E"):
                    logging.info('Error in reading secret value %s',prefixed_vault_secret_value)
                    current_secret_validation_status.at[0, 'Comparison_Result'] += prefixed_vault_secret_value

                if managed_vault_secret_value.startswith("-1 E"):
                    logging.info('Error in reading secret value %s ',managed_vault_secret_value)
                    current_secret_validation_status.at[0, 'Comparison_Result'] += managed_vault_secret_value
            
            else:

                current_secret_validation_status.at[0, 'Comparison_Result'] += "Values for both secrets read successfully."
                current_secret_validation_status.at[0, 'In_Bespoke_or_Parking_Vault_Hash'] = salted_hash(prefixed_vault_secret_value)
                current_secret_validation_status.at[0, 'In_Managed_Vault_Hash'] = salted_hash(managed_vault_secret_value)

                # Value check
                current_secret_validation_status.at[0, 'Value_Check'] = prefixed_vault_secret_value == managed_vault_secret_value
                
                # Hash Check (sanity)
                current_secret_validation_status.at[0, 'Hash_Check'] = current_secret_validation_status.at[0, 'In_Bespoke_or_Parking_Vault_Hash'] == current_secret_validation_status.at[0, 'In_Managed_Vault_Hash']

                # Expiry Check
                # current_secret_validation_status.at[0, 'Expiry_check'] = iso_datetime(current_secret['In_Bespoke_or_Parking_Vault_Secret_Expiry_Date']) == iso_datetime(current_secret['In_Managed_Vault_Secret_Expiry_Date'])
                current_secret_validation_status.at[0, 'Expiry_check'] = current_secret['In_Bespoke_or_Parking_Vault_Secret_Expiry_Date'] == current_secret['In_Managed_Vault_Secret_Expiry_Date']
                
                logging.info('For account: %s system: %s systemtypeid: %s; Secret Value Match: %s, Secret Value Hash Match: %s, Secret Value Expiry Match: %s', 
                             current_secret["In_Managed_Vault_Account_Name"],current_secret["In_Managed_Vault_System_Name"],current_secret["In_Managed_Vault_System_Type_ID"],
                             current_secret_validation_status.loc[current_secret_validation_status.index[0], 'Value_Check'], 
                             current_secret_validation_status.loc[current_secret_validation_status.index[0], 'Hash_Check'], 
                             current_secret_validation_status.loc[current_secret_validation_status.index[0], 'Expiry_check'] )            
            
            thread_safe_appender(current_secret_validation_status)
            shared_queue.task_done()
                

        except Exception as e:
            shared_queue.task_done()
            logging.info('Runtime Error in worker_thread:',str(e))
            print("Runtime Error in worker_thread: ",str(e))

#################################
##### MAIN THREAD EXECUTION #####
#################################


execution_start = datetime.datetime.now()
print("Script execution started at:", execution_start)
logging.info('Script execution started at: %s',execution_start)

# all vaults details to get details of already created vaults
# existing_vaults_response = requests.get("https://xyz{}.xyz.com/api/vaults".format(environment), headers=headers, verify=False)

salt = get_secret_value(salt_secret_name)

print(all_secrets_to_validate)
[shared_queue.put(ci) for ci in all_secrets_to_validate.to_dict('records')]
# print(shared_queue)
number_of_secrets_to_validate = all_secrets_to_validate.shape[0]

update_progress( int((total_processed / number_of_secrets_to_validate)*100) , "secrets validated: "+str(total_processed)+"          " )

# Setup thread lock which can be acquired by threads while writing to global dataframe and output file
thread_lock = threading.Lock()

for i in range(number_of_threads):
    t = threading.Thread(target = worker_thread)
    t.start()

shared_queue.join()

logging.info('Saving unsaved outputs at: %s',all_validated_secrets)
# Write any non written vault/secret details to output file
if len(all_validated_secrets.index) != 0:
    all_validated_secrets.to_csv(output_file_path, sep='`', index=False, header=False, mode='a')

execution_end = datetime.datetime.now()
print("\nScript execution completed at:", execution_end)
print("Total time taken for script execution:", (execution_end - execution_start))
logging.info('Script execution completed at: %s',execution_end)
logging.info('Total time taken for script execution: %s',(execution_end - execution_start))
