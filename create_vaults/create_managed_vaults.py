##########################
##### WORKFLOW LOGIC #####
##########################

# Step 1: Read input list for list of CI for which managed vaults need to be created
# Step 2: For each batch: call the POST /vaults/cmdb API for each CI.
# Step 3: Use the 'instanceId' created for previous step to check if orchestration was complete. Clean the orchestration results into output data format
# Step 4: Write output data to output file at specified location



import datetime, json, logging, pandas, queue, requests, time, threading, urllib3, sys

append_time = datetime.datetime.now().strftime("%d%b%Y_%H%M%S")
logging.basicConfig(filename=str("log"+append_time+".out"), format='%(asctime)s - %(levelname)s - %(message)s', datefmt='%m/%d/%Y %I:%M:%S %p', level=logging.DEBUG)


#########################################
##### USER INPUT AND VARIABLE SETUP #####
#########################################

access_token = input("Enter valid access token with permissions to create managed vaults secrets: ") or sys.argv[1] # First argument sys.argv[0] is always the script name, passed arguments start from index 1
input_file_path = input("OPTIONAL - Enter filepath to input file (absolute); DEFAULT - 'master_input_CIs.csv' in the same location as script: ") or sys.argv[2] or "master_input_CIs.csv"
output_file_path = input("OPTIONAL - Enter filepath to save output (absolute); DEFAULT - 'created_vaults[timestamp].csv' in the same location as script: ") or "created_vaults_"+append_time+".csv"
environment = input("OPTIONAL - Enter environment (-uat, -stg, -dev); DEFAULT - "" for production") or "" #sys.argv[3] or ""
number_of_threads = input("OPTIONAL - Enter number of simultaneous threads to run; DEFAULT - 5") or 5 #sys.argv[4] or 5

number_of_threads = int(number_of_threads)

headers = {'authorization' : 'Bearer {}'.format(access_token), 'content-type' : 'application/json'}

# delete api endpoint
create_managed_vault_endpoint = "https://xyz{}.xyz.com/api/vaults/cmdb".format(environment)

# instance polling endpoint
poll_status_endpoint = "https://xyz{}.xyz.com/api/result/instance/".format(environment)

# Columns in output data
# output_data_columns = ["CI", "AppDeploy", "AppPackage", "TechService", "OwnerEmail", "OrchestrationResult", "AkvName", "VaultDisplayName", "Owner"]

# normalised columns
# normalised_columns = ["name", "displayName", "systemTypeId", "name", "vault_name", "isDeleted", "updatedById", "updated"]

output_data_columns = ["CI", "OrchestrationResult", "AkvName", "VaultDisplayName", "Owner", "TechServiceName", "TechServiceNumber"]

# input data
all_vaults_to_create = pandas.read_csv(input_file_path, header=0, keep_default_na=False)

# Final Dump dataframe
all_created_vaults = pandas.DataFrame(columns = output_data_columns)

# Setup output file
all_created_vaults.to_csv(output_file_path, index=False)

# Counter to show current progress
total_processed = 0

# Thread-safe queue declaration
shared_queue = queue.Queue(maxsize=0)

urllib3.disable_warnings() # To suppress unverified https request warning


#################################
##### FUNCTION DECLARATIONS #####
#################################


# Starts the create managed vault orchestration or returns error thrown while starting orchestration
def start_create_vaults_orchestration(ci):
    
    request_body = {"cmdbEntityID": ci}
    try:
        logging.info('Request body: %s',json.dumps(request_body))
        response = requests.post(create_managed_vault_endpoint, headers=headers, data=json.dumps(request_body), verify=False)
        
        # Orchestration started successfully
        if response.status_code==202:
            return response.json()['instanceId']
        
        # vault exists with given CI
        elif response.status_code==400 and response.json()['message'].startswith("KeyVault already exists"):
            return "0 "+response.json()['message']
        
        # other failure
        else:
            return "-1 Error while starting create vault orchestration "+str(response.status_code)+" "+str(response.content)
        
    except Exception as e:
        return "-1 Exception while starting create vault orchestration "+str(e)
    

# Checks for the status of the create managed vault orchestration
def poll_orchestration_status(ci, instanceId):
    orchestration_status_code = 202
    try:
        while orchestration_status_code == 202:
            # Wait for 20s 
            time.sleep(20)
            response = requests.get(poll_status_endpoint+instanceId, headers=headers, verify=False)
            orchestration_status_code = response.status_code
            
            if orchestration_status_code == 202:
                continue

            elif orchestration_status_code == 200:
                # orchestration_result = pandas.json_normalize(response.json()['result'], sep='_', errors='ignore').reindex(columns=normalised_columns).fillna('')
                # Creating the dataframe for the output by merging input list using left join to get vault owner email
                current_created_vault = pandas.DataFrame(columns = output_data_columns)
    
                current_created_vault.at[0, 'CI'] = ci
                current_created_vault.at[0, 'OrchestrationResult'] = response.json()['customStatus']
                current_created_vault.at[0, 'AkvName'] = response.json()['result'][0]['name']
                current_created_vault.at[0, 'VaultDisplayName'] = response.json()['result'][0]['displayName']
                current_created_vault.at[0, 'Owner'] = response.json()['result'][1]['userPrincipalName'] # post bugfix change reference to response.json()['result'][0]['owner']
                current_created_vault.at[0, 'TechServiceName'] = response.json()['result'][0]['techServiceName']
                current_created_vault.at[0, 'TechServiceNumber'] = response.json()['result'][0]['techServiceNumber']
                return current_created_vault

            else:
                return "-2 " + json.dumps(response.json()) 
             
    except Exception as e:
        return "-2 Exception while checking for orchestration status "+str(e)

# Update vault results to final dump
def thread_safe_appender(ci, result):
    global all_created_vaults, output_data_columns, thread_lock
    # Dataframe to store secret data for vault
    current_vault_status = pandas.DataFrame(columns = output_data_columns)
    current_vault_status.at[0, 'CI'] = ci
    
    if isinstance(result, str):
        current_vault_status.at[0, 'OrchestrationResult'] = result
    else:
        current_vault_status = result
    
    # Acquire tread lock to write to global dataframe/output file
    thread_lock.acquire()
    all_created_vaults = pandas.concat([all_created_vaults, current_vault_status], ignore_index=True)
    if len(all_created_vaults.index) >= 50:  
        try:
            all_created_vaults.to_csv(output_file_path, index=False, header=False, mode='a')
            # save_to_csv(all_vault_secrets)
            all_created_vaults = all_created_vaults[0:0]
        except Exception as e:
            logging.error('thread_safe_appender: Error while saving to file: %s',e)
            logging.error('thread_safe_appender: DF - %s',all_created_vaults.to_string())
            logging.error('thread_safe_appender: List of failed writes: %s',all_created_vaults.to_string())
            all_created_vaults = all_created_vaults[0:0]
    thread_lock.release()


# Function to show a visual progress bar
def update_progress(progress, message):
    print('\r[ {0}{1} ] {2}% {3}'.format('#' * int(progress/2), ' ' * int(50 - progress/2), progress, message),end="")


# Caller function which will be multi-threaded
def worker_thread():
    while not shared_queue.empty():
        try:

            # Get ci from queue
            current_ci = shared_queue.get()

            # Increment counter in thread safe manner
            global total_processed
            thread_lock.acquire()
            total_processed += 1
            thread_lock.release()

            # Update Progress bar
            update_progress( int((total_processed / number_of_vaults_in_subscription)*100) , "CIs accessed: "+str(total_processed)+"          " )
            current_ci = current_ci['CI']
            logging.info('Processing CI: %s',current_ci)

            # start orchestration to create vault
            create_vault_orchestration = start_create_vaults_orchestration(current_ci)

            if create_vault_orchestration.startswith("0 ") or create_vault_orchestration.startswith("-"):
               logging.info('No vault creation orchestration started for CI: %s',current_ci)
               thread_safe_appender(current_ci, create_vault_orchestration)
            
            else:
                logging.info('Vault creation orchestration started for CI: %s with orchestrationId: %s',current_ci, create_vault_orchestration)
                create_vault_orchestration_result = poll_orchestration_status(current_ci, create_vault_orchestration)
                thread_safe_appender(current_ci, create_vault_orchestration_result)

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

print(all_vaults_to_create)
[shared_queue.put(ci) for ci in all_vaults_to_create.to_dict('records')]
# print(shared_queue)
number_of_vaults_in_subscription = all_vaults_to_create.shape[0]

# Setup thread lock which can be acquired by threads while writing to global dataframe and output file
thread_lock = threading.Lock()

for i in range(number_of_threads):
    t = threading.Thread(target = worker_thread)
    t.start()

shared_queue.join()

logging.info('Script execution started at: %s',all_created_vaults)
# Write any non written vault/secret details to output file
if len(all_created_vaults.index) != 0:
    all_created_vaults.to_csv(output_file_path, index=False, header=False, mode='a')

execution_end = datetime.datetime.now()
print("\nScript execution completed at:", execution_end)
print("Total time taken for script execution:", (execution_end - execution_start))
logging.info('Script execution completed at: %s',execution_end)
logging.info('Total time taken for script execution: %s',(execution_end - execution_start))
