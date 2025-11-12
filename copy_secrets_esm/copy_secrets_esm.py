##########################
##### WORKFLOW LOGIC #####
##########################

# Step 1: Read input list for list of secrets to be copied
# Step 2: For each secret: call the Azure Durable function for each vault.
# Step 3: Use the returned URL in previous step API response check if orchestration was complete. Clean the orchestration results into output data format
# Step 4: Write output data to output file at specified location



import datetime, json, logging, pandas, queue, requests, time, threading, urllib3, sys, getpass

append_time = datetime.datetime.now().strftime("%d%b%Y_%H%M%S")
logging.basicConfig(filename=str("log"+append_time+".out"), format='%(asctime)s - %(levelname)s - %(message)s', datefmt='%m/%d/%Y %I:%M:%S %p', level=logging.DEBUG)


#########################################
##### USER INPUT AND VARIABLE SETUP #####
#########################################

identity_client_id = getpass.getpass("Enter client id of SPN having manager and reader permissions on vaults to copy: ") or sys.argv[1] # First argument sys.argv[0] is always the script name, passed arguments start from index 1
identity_client_secret = getpass.getpass("Enter client secret of client id of SPN having manager and reader permissions on vaults to copy: ") or sys.argv[2]
input_file_path = input("OPTIONAL - Enter filepath of input file (absolute); DEFAULT - 'master_input_vaults_to_migrate.csv' in the same location as script: ") or sys.argv[3] or"master_input_vaults_to_migrate.csv"
output_file_path = input("OPTIONAL - Enter filepath to save output (absolute); DEFAULT - 'migrated_vaults_[timestamp].csv' in the same location as script: ") or"migrated_vaults_"+append_time+".csv"
environment = input("OPTIONAL - Enter environment (-qa, -stg, -prod); DEFAULT - 'qa' for qa") or "qa"#sys.argv[4] or ""
auth_scope = input("OPTIONAL - Enter number of simultaneous threads to run; DEFAULT - qa scope") or "appid/.default" #sys.argv[5]
number_of_threads = input("OPTIONAL - Enter number of simultaneous threads to run; DEFAULT - 5") or 1 #sys.argv[6] or  10

number_of_threads = int(number_of_threads)

# to generate access token for identity
auth_payload = {
    'client_id': identity_client_id,
    'client_secret': identity_client_secret,
    'grant_type': 'client_credentials',
    'scope': auth_scope
}

# auth endpoint
sso_endpoint = "https://login.microsoftonline.com/ea80952e-a476-42d4-aaf4-5457852b0f7e/oauth2/v2.0/token"

# azure function api endpoint
copy_secrets_endpoint = "https://xyz.xyz.appserviceenvironment.net/api/xyz?code=123456789"

# normalised columns
normalised_columns = ["SourceAkvName", "TargetAkvName", "TargetFolderName", "Prefix"]

# output columns
output_data_columns = ["SourceAkvName", "TargetAkvName", "TargetFolderName", "Prefix", "instanceId", "runtimeStatus", "customStatus", "output", "createdTime", "lastUpdatedTime"]

# Counter to show current progress
total_processed = 0

# Thread-safe queue declaration
shared_queue = queue.Queue(maxsize=0)

urllib3.disable_warnings() # To suppress unverified https request warning


#################################
##### FUNCTION DECLARATIONS #####
#################################


# Create access token
def create_access_token(sso_endpoint, request_body):
    try:
        logging.info('Request body: %s',json.dumps(request_body))
        response = requests.post(sso_endpoint, headers = {'Content-Type': 'application/x-www-form-urlencoded'}, data=request_body, verify=False)
        
        # Orchestration started successfully
        if response.status_code==200:
            return response.json()['access_token']
        
        # other failure
        else:
            return "-1 Error while creating access token "+str(response.status_code)+" "+str(response.content)
        
    except Exception as e:
        return "-1 Exception while creating access token "+str(e)



# Starts the move secrets orchestration or returns error thrown while starting orchestration
def start_copy_secrets_orchestration(current_vault):
    global access_token, environment, copy_secrets_endpoint
    request_body = {
        "currentVaultName": current_vault['SourceAkvName'], 
        "destinationVaultName": current_vault['TargetAkvName'],
        "folderName": current_vault['TargetFolderName'],
        "appendText": current_vault['Prefix'],
        "accessToken": access_token,
        "env": environment
    }
    try:
        logging.info('Request body: %s',json.dumps(request_body))
        response = requests.post(copy_secrets_endpoint, headers={'Content-Type': 'application/json'}, data=json.dumps(request_body), verify=False)
        
        # Orchestration started successfully
        if response.status_code==202:
            return response.json()
        
        # other failure
        else:
            return "-1 Error while starting move secrets orchestration "+str(response.status_code)+" "+str(response.content)
        
    except Exception as e:
        return "-1 Exception while starting move secrets orchestration "+str(e)
    

# Checks for the status of the move secret orchestration
def poll_orchestration_status(orchestration):
    global output_data_columns
    orchestration_status_code = 202
    try:
        while orchestration_status_code == 202:
            # Wait for 10s 
            time.sleep(10)
            response = requests.get(orchestration['StatusQueryGetUri'], verify=False)
            orchestration_status_code = response.status_code
            
            if orchestration_status_code == 202:
                continue

            elif orchestration_status_code == 200:
                current_copied_vault = pandas.json_normalize(response.json(), sep='_', errors='ignore').reindex(columns=output_data_columns).fillna('')
                current_copied_vault.at[0, 'SourceAkvName'] = response.json()['input']['currentVaultName']
                current_copied_vault.at[0, 'TargetAkvName'] = response.json()['input']['DestinationVaultName']
                current_copied_vault.at[0, 'TargetFolderName'] = response.json()['input']['FolderName']
                current_copied_vault.at[0, 'Prefix'] = response.json()['input']['AppendText']
                return current_copied_vault

            else:
                return "-2 " + json.dumps(response.json()) 
             
    except Exception as e:
        return "-2 Exception while checking for orchestration status "+str(e)


# Update vault results to final dump
def thread_safe_appender(current_vault, orchestration_result):
    global all_copied_vaults, output_data_columns, thread_lock
    # Dataframe to store secret data for vault
    current_vault_status = pandas.DataFrame(columns = output_data_columns)
    # current_vault_status.loc[0, list(current_vault.keys())] = list(current_vault.values())
    current_vault_status = pandas.DataFrame([current_vault]).reindex(columns=output_data_columns, fill_value="")
    
    if isinstance(orchestration_result, str):
        current_vault_status.at[0, 'runtimeStatus'] = orchestration_result
    else:
        # current_vault_status.loc[0, list(orchestration_result.keys())] = orchestration_result.values
        current_vault_status = orchestration_result

    # Acquire tread lock to write to global dataframe/output file
    thread_lock.acquire()
    all_copied_vaults = pandas.concat([all_copied_vaults, current_vault_status], ignore_index=True)
    if len(all_copied_vaults.index) >= 50:  
        try:
            all_copied_vaults.to_csv(output_file_path, sep='`', index=False, header=False, mode='a')
            # save_to_csv(all_vault_secrets)
            all_copied_vaults = all_copied_vaults[0:0]
        except Exception as e:
            logging.error('thread_safe_appender: Error while saving to file: %s',e)
            logging.error('thread_safe_appender: DF - %s',all_copied_vaults.to_string())
            logging.error('thread_safe_appender: List of failed writes: %s',all_copied_vaults.to_string())
            all_copied_vaults = all_copied_vaults[0:0]
    thread_lock.release()


# Function to show a visual progress bar
def update_progress(progress, message):
    print('\r[ {0}{1} ] {2}% {3}'.format('#' * int(progress/2), ' ' * int(50 - progress/2), progress, message),end="")


# Caller function which will be multi-threaded
def worker_thread():
    while not shared_queue.empty():
        try:

            # Get ci from queue
            current_vault = shared_queue.get()

            # Increment counter in thread safe manner
            global total_processed, number_of_vaults_to_copy
            thread_lock.acquire()
            total_processed += 1
            thread_lock.release()

            # current_destination_folder_name = "/" if current_vault['TargetFolderName'] is None or current_vault['TargetFolderName'] == "" else current_vault['TargetFolderName']
            logging.info('Processing vault with azure vault akv name: %s with destination vault akv name: %s and folder name: %s and copied secret prefix: %s',current_vault['SourceAkvName'], current_vault['TargetAkvName'], current_vault['TargetFolderName'], current_vault['Prefix'])

            # start orchestration to create vault
            copy_secrets_orchestration = start_copy_secrets_orchestration(current_vault)

            if isinstance(copy_secrets_orchestration, str):
                logging.info('No copy orchestration started for azure vault akv name: %s with destination vault akv name: %s and folder name: %s and copied secret prefix: %s',current_vault['SourceAkvName'], current_vault['TargetAkvName'], current_vault['TargetFolderName'], current_vault['Prefix'])
                thread_safe_appender(current_vault, copy_secrets_orchestration)
            
            else:
                logging.info('Copy orchestration started for azure vault akv name: %s with destination vault akv name: %s and folder name: %s and copied secret prefix: %s',current_vault['SourceAkvName'], current_vault['TargetAkvName'], current_vault['TargetFolderName'], current_vault['Prefix'])
                copy_secrets_orchestration_result = poll_orchestration_status(copy_secrets_orchestration)
                thread_safe_appender(current_vault, copy_secrets_orchestration_result)

            # Update Progress bar
            update_progress( int((total_processed / number_of_vaults_to_copy)*100) , "vaults copied: "+str(total_processed)+"          " )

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

# input data
all_vaults_to_copy = pandas.read_csv(input_file_path, header=0, keep_default_na=False)

# Final Dump dataframe
all_copied_vaults = pandas.DataFrame(columns = output_data_columns)

# Setup output file
all_copied_vaults.to_csv(output_file_path, sep='`', index=False)

access_token = create_access_token(sso_endpoint, auth_payload)


print(all_vaults_to_copy)
[shared_queue.put(ci) for ci in all_vaults_to_copy.to_dict('records')]
# print(shared_queue)
number_of_vaults_to_copy = all_vaults_to_copy.shape[0]

update_progress( int((total_processed / number_of_vaults_to_copy)*100) , "vaults copied: "+str(total_processed)+"          " )

# Setup thread lock which can be acquired by threads while writing to global dataframe and output file
thread_lock = threading.Lock()

for i in range(number_of_threads):
    t = threading.Thread(target = worker_thread)
    t.start()

shared_queue.join()

logging.info('Ending all_copied_vaults: %s',all_copied_vaults)
# Write any non written vault/secret details to output file
if len(all_copied_vaults.index) != 0:
    all_copied_vaults.to_csv(output_file_path, sep='`', index=False, header=False, mode='a')

execution_end = datetime.datetime.now()
print("\nScript execution completed at:", execution_end)
print("Total time taken for script execution:", (execution_end - execution_start))
logging.info('Script execution completed at: %s',execution_end)
logging.info('Total time taken for script execution: %s',(execution_end - execution_start))