##########################
##### WORKFLOW LOGIC #####
##########################

# Step 1: Read input list for list of CI for which managed vaults need to be created
# Step 2: For each batch: call the POST /vaults/cmdb API for each CI.
# Step 3: Use the 'instanceId' created for previous step to check if orchestration was complete. Update vault creation orchestration results into output data
# Step 4: If no error in vault creation (other that pre-existing vault), call the POST /folders API for each CI
# Step 5: Use the 'instanceId' created for previous step to check if orchestration was complete. Update folder creation orchestration results into output data
# Step 6: Write output data to output file at specified location



import datetime, json, logging, pandas, queue, requests, time, threading, urllib3, sys

append_time = datetime.datetime.now().strftime("%d%b%Y_%H%M%S")
logging.basicConfig(filename=str("log"+append_time+".out"), format='%(asctime)s - %(levelname)s - %(message)s', datefmt='%m/%d/%Y %I:%M:%S %p', level=logging.DEBUG)


#########################################
##### USER INPUT AND VARIABLE SETUP #####
#########################################

access_token = input("Enter valid access token with permissions to create managed vaults secrets: ") or sys.argv[1] # First argument sys.argv[0] is always the script name, passed arguments start from index 1
input_file_path = input("OPTIONAL - Enter filepath to input file (absolute); DEFAULT - 'master_input_CIs.csv' in the same location as script: ") or sys.argv[2] or "master_input_CI_folders.csv"
output_file_path = input("OPTIONAL - Enter filepath to save output (absolute); DEFAULT - 'created_vaults_folders_[timestamp].csv' in the same location as script: ") or "created_vaults_folders_"+append_time+".csv"
environment = input("OPTIONAL - Enter environment (-uat, -stg, -dev); DEFAULT - '' for production") or "" #sys.argv[3] or ""
number_of_threads = input("OPTIONAL - Enter number of simultaneous threads to run; DEFAULT - 5") or 5 #sys.argv[4] or 5

number_of_threads = int(number_of_threads)

headers = {'authorization' : 'Bearer {}'.format(access_token), 'content-type' : 'application/json'}

# create managed vault api endpoint
create_managed_vault_endpoint = "https://xyz{}.xyz.com/api/vaults/cmdb".format(environment)

# create folder api endpoint
create_folder_endpoint = "https://xyz{}.xyz.com/api/folders".format(environment)

# instance polling endpoint
poll_status_endpoint = "https://xyz{}.xyz.com/api/result/instance/".format(environment)

# Columns in output data
# output_data_columns = ["CI", "AppDeploy", "AppPackage", "TechService", "OwnerEmail", "OrchestrationResult", "AkvName", "VaultDisplayName", "Owner"]

# normalised columns
# normalised_columns = ["name", "displayName", "systemTypeId", "name", "vault_name", "isDeleted", "updatedById", "updated"]

output_data_columns = ["VaultDisplayName", "notes", "CI", "FolderName", "VaultCreationResult", "FolderCreationResult", "VaultOwner"]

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
            return "+1 "+response.json()['message']
        
        # other failure
        else:
            return "-1 Error while starting create vault orchestration "+str(response.status_code)+" "+str(response.content)
        
    except Exception as e:
        return "-1 Exception while starting create vault orchestration "+str(e)


# Starts the create folder orchestration or returns error thrown while starting orchestration
def start_create_folders_orchestration(notes, vaultName, folderName):
    
    request_body = {
        "notes": notes,
        "vaultName": vaultName,
        "folderName": folderName
    }
    try:
        logging.info('Request body: %s',json.dumps(request_body))
        response = requests.post(create_folder_endpoint, headers=headers, data=json.dumps(request_body), verify=False)
        
        # Orchestration started successfully
        if response.status_code==202:
            return response.json()['instanceId']
        
        # folder exists with given name in given vault
        elif response.status_code==400 and response.json()['message'].startswith("Folder with the name"):
            return "+1 "+response.json()['message']
        
        # other failure
        else:
            return "-1 Error while starting create folder orchestration "+str(response.status_code)+" "+str(response.content)
        
    except Exception as e:
        return "-1 Exception while starting create folder orchestration "+str(e)


# Checks for the status of the create managed vault orchestration
def poll_orchestration_status(instanceId):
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
                return response.json()

            else:
                return "-2 " + json.dumps(response.json()) 
             
    except Exception as e:
        return "-2 Exception while checking for orchestration status "+str(e)


# Optional method for code to update vault notes
def start_update_vault_notes_orchestration(vaultName, notes):
    
    request_body = {"notes": notes, "vaultName": vaultName}
    try:
        logging.info('Request body: %s',json.dumps(request_body))
        response = requests.put(create_managed_vault_endpoint, headers=headers, data=json.dumps(request_body), verify=False)
        
        # Orchestration started successfully
        if response.status_code==202:
            return poll_orchestration_status(response.json()['instanceId'])['customStatus']
        
        # other failure
        else:
            return "-1 Error while updating vault notes "+str(response.status_code)+" "+str(response.content)
        
    except Exception as e:
        return "-1 Exception while updating vault notes "+str(e)

# Update vault results to final dump
def thread_safe_appender(current_vault_folder_result):
    global all_created_vaults, thread_lock
    
    # Acquire tread lock to write to global dataframe/output file
    thread_lock.acquire()
    all_created_vaults = pandas.concat([all_created_vaults, current_vault_folder_result], ignore_index=True)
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

# function to resolve env specific managed vault name prefix
def resolve_managed_vault_name(ci):
    if environment == '':
        return ("PROD-"+ci)
    else:
        return (environment[1:].upper()+"-"+ci)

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
            logging.info('Processing CI: %s',current_ci)

            # Setup current vault's output dataframe
            current_vault_folder_status = pandas.DataFrame(columns = output_data_columns)
            setup_row = {col: current_ci.get(col, "") for col in current_vault_folder_status.columns}
            current_vault_folder_status = pandas.concat([current_vault_folder_status, pandas.DataFrame([setup_row])], ignore_index=True)
            current_ci = current_ci['CI']

            # start orchestration to create vault
            create_vault_orchestration = start_create_vaults_orchestration(current_ci)

            # Vault creation
            if create_vault_orchestration.startswith("-"):
                logging.info('No vault creation orchestration started for CI: %s',current_ci)
                current_vault_folder_status.at[0, 'VaultCreationResult'] = create_vault_orchestration
                current_vault_folder_status.at[0, 'FolderCreationResult'] = "Folder creation not attempted, check vault creation result"
                thread_safe_appender(current_vault_folder_status)
                shared_queue.task_done()
                return
            
            else:
                if create_vault_orchestration.startswith("+"):
                    logging.info('Vault already exists for CI: %s',current_ci) 
                    current_vault_folder_status.at[0, 'VaultCreationResult'] = "Vault already exists for CI"              
                else:    
                    logging.info('Vault creation orchestration started for CI: %s with orchestrationId: %s',current_ci, create_vault_orchestration)
                    create_vault_orchestration_result = poll_orchestration_status(create_vault_orchestration)
                    if isinstance(create_vault_orchestration_result, dict):
                        current_vault_folder_status.at[0, 'VaultCreationResult'] = create_vault_orchestration_result['customStatus']
                        current_vault_folder_status.at[0, 'VaultOwner'] = create_vault_orchestration_result['result'][0]['owner']
                        # Update the notes section of the vault only if newly created vault
                        if current_vault_folder_status.at[0, 'VaultCreationResult'] == "CreateKeyVaultsWorkflow successfully completed.":
                            notes_update_status = start_update_vault_notes_orchestration(resolve_managed_vault_name(current_ci), current_vault_folder_status.at[0, 'FolderName'])
                            current_vault_folder_status.at[0, 'VaultCreationResult'] += notes_update_status
                    else :
                        logging.info('Vault creation orchestration failed for CI: %s',current_ci)
                        current_vault_folder_status.at[0, 'VaultCreationResult'] = create_vault_orchestration_result
                        current_vault_folder_status.at[0, 'FolderCreationResult'] = "Folder creation not attempted, check vault creation result"
                        thread_safe_appender(current_vault_folder_status)
                        shared_queue.task_done()
                        return

            # Folder creation
            current_folderName = current_vault_folder_status.at[0, 'FolderName']
            current_folderNotes = current_vault_folder_status.at[0, 'notes']
            create_folder_orchestration = start_create_folders_orchestration(
                current_folderNotes,
                resolve_managed_vault_name(current_ci),
                current_folderName
            )
            if create_folder_orchestration.startswith("-"):
                logging.info('No folder creation orchestration started for CI and folderName: %s, %s',current_ci, current_folderName)
                current_vault_folder_status.at[0, 'FolderCreationResult'] = create_folder_orchestration
                thread_safe_appender(current_vault_folder_status)
                shared_queue.task_done()
                return
            else:
                if create_folder_orchestration.startswith("+"):
                    logging.info('Folder already exists for CI and folderName: %s, %s',current_ci, current_folderName) 
                    current_vault_folder_status.at[0, 'FolderCreationResult'] = "Folder already exists in CI's vault"              
                else:    
                    logging.info('Folder creation orchestration started for CI and folderName: %s, %s with orchestrationId: %s',current_ci, current_folderName, create_vault_orchestration)
                    create_folder_orchestration_result = poll_orchestration_status(create_folder_orchestration)
                    if isinstance(create_folder_orchestration_result, dict):
                        current_vault_folder_status.at[0, 'FolderCreationResult'] = create_folder_orchestration_result['customStatus']
                    else :
                        logging.info('Folder creation orchestration failed for CI and : %s',current_ci)
                        current_vault_folder_status.at[0, 'FolderCreationResult'] = create_vault_orchestration_result
                        thread_safe_appender(current_vault_folder_status)
                        shared_queue.task_done()
                        return
            
            
            thread_safe_appender(current_vault_folder_status)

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
