##########################
##### WORKFLOW LOGIC #####
##########################

# Step 1: Read input list for list of secrets to be moved
# Step 2: For each secret: call the POST /secrets/Move API for each secret.
# Step 3: Use the 'instanceId' created for previous step to check if orchestration was complete. Clean the orchestration results into output data format
# Step 4: Write output data to output file at specified location



import datetime, json, logging, pandas, queue, requests, time, threading, urllib3, sys

append_time = datetime.datetime.now().strftime("%d%b%Y_%H%M%S")
logging.basicConfig(filename=str("log"+append_time+".out"), format='%(asctime)s - %(levelname)s - %(message)s', datefmt='%m/%d/%Y %I:%M:%S %p', level=logging.DEBUG)


#########################################
##### USER INPUT AND VARIABLE SETUP #####
#########################################

access_token = input("Enter valid access token with permissions to create managed vaults secrets: ") or sys.argv[1] # First argument sys.argv[0] is always the script name, passed arguments start from index 1
input_file_path = input("OPTIONAL - Enter filepath of input file (absolute); DEFAULT - 'master_input_secrets_to_move.csv' in the same location as script: ") or sys.argv[2] or"master_input_secrets_to_move.csv"
output_file_path = input("OPTIONAL - Enter filepath to save output (absolute); DEFAULT - 'moved_secrets_[timestamp].csv' in the same location as script: ") or"moved_secrets_"+append_time+".csv"
environment = input("OPTIONAL - Enter environment (-uat, -stg, -dev); DEFAULT - "" for production") or ""#sys.argv[3] or ""
number_of_threads = input("OPTIONAL - Enter number of simultaneous threads to run; DEFAULT - 10") or 10 #sys.argv[4] or  10

number_of_threads = int(number_of_threads)

headers = {'authorization' : 'Bearer {}'.format(access_token), 'content-type' : 'application/json'}

# delete api endpoint
move_secrets_endpoint = "https://xyz{}.xyz.com/api/secrets/Move".format(environment)

# instance polling endpoint
poll_status_endpoint = "https://xyz{}.xyz.com/api/result/instance/".format(environment)

# normalised columns
normalised_columns = ["AzureSecretName", "OrchestrationStatus", "DestinationAkvName", "DestinationAkvFolderName"]

output_data_columns = ["TargetAkvName", "TargetFolderName", "AccountName", "SystemName", "SystemTypeId", "AzureSecretName", "SourceVaultDisplayName", "SourceAkvName", "DestinationAkvName", "DestinationAkvFolderName", "OrchestrationStatus"]

# input data
all_secrets_to_move = pandas.read_csv(input_file_path, header=0, keep_default_na=False)

# Final Dump dataframe
all_moved_secrets = pandas.DataFrame(columns = output_data_columns)

# Setup output file
all_moved_secrets.to_csv(output_file_path, sep='`', index=False)

# Counter to show current progress
total_processed = 0

# Thread-safe queue declaration
shared_queue = queue.Queue(maxsize=0)

urllib3.disable_warnings() # To suppress unverified https request warning


#################################
##### FUNCTION DECLARATIONS #####
#################################


# Starts the move secrets orchestration or returns error thrown while starting orchestration
def start_move_secrets_orchestration(azure_secret_name, destination_vault_akvname, destination_folder_name):
    
    request_body = {"secretsNames": [azure_secret_name], "destinationVaultName": destination_vault_akvname, "destinationFolderName": destination_folder_name}
    try:
        logging.info('Request body: %s',json.dumps(request_body))
        response = requests.post(move_secrets_endpoint, headers=headers, data=json.dumps(request_body), verify=False)
        
        # Orchestration started successfully
        if response.status_code==202:
            return response.json()['instanceId']
        
        # other failure
        else:
            return "-1 Error while starting move secrets orchestration "+str(response.status_code)+" "+str(response.content)
        
    except Exception as e:
        return "-1 Exception while starting move secrets orchestration "+str(e)
    

# Checks for the status of the move secret orchestration
def poll_orchestration_status(azure_secret_name, instanceId):
    orchestration_status_code = 202
    try:
        while orchestration_status_code == 202:
            # Wait for 10s 
            time.sleep(10)
            response = requests.get(poll_status_endpoint+instanceId, headers=headers, verify=False)
            orchestration_status_code = response.status_code
            
            if orchestration_status_code == 202:
                continue

            elif orchestration_status_code == 200:
                # orchestration_result = pandas.json_normalize(response.json()['result'], sep='_', errors='ignore').reindex(columns=normalised_columns).fillna('')
                # Creating the dataframe for the output by merging input list using left join to get vault owner email
                current_moved_secret = pandas.DataFrame(columns = normalised_columns)
    
                current_moved_secret.at[0, 'AzureSecretName'] = azure_secret_name
                current_moved_secret.at[0, 'OrchestrationStatus'] = response.json()['customStatus']
                current_moved_secret.at[0, 'DestinationAkvName'] = response.json()['result'][0]['vault']['name']
                current_moved_secret.at[0, 'DestinationAkvFolderName'] = response.json()['result'][0]['folder']['name']
                return current_moved_secret

            else:
                return "-2 " + json.dumps(response.json()) 
             
    except Exception as e:
        return "-2 Exception while checking for orchestration status "+str(e)


# Update vault results to final dump
def thread_safe_appender(azure_secret_name, result):
    global all_moved_secrets, output_data_columns, thread_lock
    # Dataframe to store secret data for vault
    current_secret_status = pandas.DataFrame(columns = normalised_columns)
    current_secret_status.at[0, 'AzureSecretName'] = azure_secret_name
    
    if isinstance(result, str):
        current_secret_status.at[0, 'OrchestrationStatus'] = result
    else:
        current_secret_status = result
    
    current_secret_status = current_secret_status.merge(all_secrets_to_move, on='AzureSecretName', how='inner')

    # Acquire tread lock to write to global dataframe/output file
    thread_lock.acquire()
    all_moved_secrets = pandas.concat([all_moved_secrets, current_secret_status], ignore_index=True)
    if len(all_moved_secrets.index) >= 50:  
        try:
            all_moved_secrets.to_csv(output_file_path, sep='`', index=False, header=False, mode='a')
            # save_to_csv(all_vault_secrets)
            all_moved_secrets = all_moved_secrets[0:0]
        except Exception as e:
            logging.error('thread_safe_appender: Error while saving to file: %s',e)
            logging.error('thread_safe_appender: DF - %s',all_moved_secrets.to_string())
            logging.error('thread_safe_appender: List of failed writes: %s',all_moved_secrets.to_string())
            all_moved_secrets = all_moved_secrets[0:0]
    thread_lock.release()


# Function to show a visual progress bar
def update_progress(progress, message):
    print('\r[ {0}{1} ] {2}% {3}'.format('#' * int(progress/2), ' ' * int(50 - progress/2), progress, message),end="")


# Caller function which will be multi-threaded
def worker_thread():
    while not shared_queue.empty():
        try:

            # Get ci from queue
            current_secret = shared_queue.get()

            # Increment counter in thread safe manner
            global total_processed
            thread_lock.acquire()
            total_processed += 1
            thread_lock.release()

            # Update Progress bar
            update_progress( int((total_processed / number_of_secrets_to_move)*100) , "CIs accessed: "+str(total_processed)+"          " )
            current_azure_secret_name = current_secret['AzureSecretName']
            current_destination_vault_akvname = current_secret['TargetAkvName']
            current_destination_folder_name = "/" if current_secret['TargetFolderName'] is None or current_secret['TargetFolderName'] == "" else current_secret['TargetFolderName']
            logging.info('Processing secret with azure secret name: %s with destination vault with akv name: %s and folder name: %s',current_azure_secret_name, current_destination_vault_akvname, current_destination_folder_name)

            # start orchestration to create vault
            move_secrets_orchestration = start_move_secrets_orchestration(current_azure_secret_name, current_destination_vault_akvname, current_destination_folder_name)

            if move_secrets_orchestration.startswith("0 ") or move_secrets_orchestration.startswith("-"):
               logging.info('No move secrets orchestration started for secret with azure secret name: %s with destination vault with akv name: %s and folder name: %s',current_azure_secret_name, current_destination_vault_akvname, current_destination_folder_name)
               thread_safe_appender(current_azure_secret_name, move_secrets_orchestration)
            
            else:
                logging.info('Move secrets orchestration started for secret with azure secret name: %s with destination vault with akv name: %s and folder name: %s',current_azure_secret_name, current_destination_vault_akvname, current_destination_folder_name)
                move_secrets_orchestration_result = poll_orchestration_status(current_azure_secret_name, move_secrets_orchestration)
                thread_safe_appender(current_azure_secret_name, move_secrets_orchestration_result)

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

print(all_secrets_to_move)
[shared_queue.put(ci) for ci in all_secrets_to_move.to_dict('records')]
# print(shared_queue)
number_of_secrets_to_move = all_secrets_to_move.shape[0]

# Setup thread lock which can be acquired by threads while writing to global dataframe and output file
thread_lock = threading.Lock()

for i in range(number_of_threads):
    t = threading.Thread(target = worker_thread)
    t.start()

shared_queue.join()

logging.info('Ending all_moved_secrets: %s',all_moved_secrets)
# Write any non written vault/secret details to output file
if len(all_moved_secrets.index) != 0:
    all_moved_secrets.to_csv(output_file_path, sep='`', index=False, header=False, mode='a')

execution_end = datetime.datetime.now()
print("\nScript execution completed at:", execution_end)
print("Total time taken for script execution:", (execution_end - execution_start))
logging.info('Script execution completed at: %s',execution_end)
logging.info('Total time taken for script execution: %s',(execution_end - execution_start))