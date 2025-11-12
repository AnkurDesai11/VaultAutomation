##########################
##### WORKFLOW LOGIC #####
##########################

# Step 1: Read input list for list of bespoke vaults whose roles need to be coped over to folder in managed vaults
# Step 2: For each row: call the GET /roleassignments API for bespoke vault in row.
# Step 3: Convert role assignments received in above response to input json format accepted by POST ​/roleassignments​/list
# Step 4: Use POST ​/roleassignments​/list for each corresponding fodler/managed vault pair to replicate role assignments
# Step 5: Use the 'instanceId' created for previous step to check if orchestration was complete. If user(s) are highlighted as invalid (disbaled) then remove roles corresponding to those users and retry previous step. This will have to be repeated for number of invalid users
# Step 6: Write output data to output file at specified location



import datetime, json, logging, pandas, queue, requests, time, threading, urllib3, sys

append_time = datetime.datetime.now().strftime("%d%b%Y_%H%M%S")
logging.basicConfig(filename=str("log"+append_time+".out"), format='%(asctime)s - %(levelname)s - %(message)s', datefmt='%m/%d/%Y %I:%M:%S %p', level=logging.DEBUG)


#########################################
##### USER INPUT AND VARIABLE SETUP #####
#########################################

access_token = input("Enter valid access token with permissions to create managed vaults secrets: ") or sys.argv[1] # First argument sys.argv[0] is always the script name, passed arguments start from index 1
input_file_path = input("OPTIONAL - Enter filepath to input file (absolute); DEFAULT - 'master_input_vaults_to_folder_roles_copy.csv' in the same location as script: ") or sys.argv[2] or "master_input_bvaults_to_mfolder_roles_copy.csv"
output_file_path = input("OPTIONAL - Enter filepath to save output (absolute); DEFAULT - 'created_roles[timestamp].csv' in the same location as script: ") or "created_roles_"+append_time+".csv"
environment = input("OPTIONAL - Enter environment (-uat, -stg, -dev); DEFAULT - "" for production") or "" #sys.argv[3] or ""
number_of_threads = input("OPTIONAL - Enter number of simultaneous threads to run; DEFAULT - 5") or 10 #sys.argv[4] or 5

number_of_threads = int(number_of_threads)

headers = {'authorization' : 'Bearer {}'.format(access_token), 'content-type' : 'application/json'}

# read api endpoint
read_role_assignments_endpoint = "https://xyz{}.xyz.com/api/roleassignments?vaultName=".format(environment)

# create role assignments api endpoint
create_role_assignments_endpoint = "https://xyz{}.xyz.com/api/roleassignments/list".format(environment)

# instance polling endpoint
poll_status_endpoint = "https://xyz{}.xyz.com/api/result/instance/".format(environment)

# Columns in output data
output_data_columns = ["Vault", "ManagedVault", "Folder", "OrchestrationResult", "InvalidUpns", "UpnsNotFound", "RoleAlreadyAssigned", "SpnNotAdminConsented"]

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


# Formats received role assignments into request json for create role assignments API
def format_role_assignments(vaultFolders, get_response):
    payload = {
        "suppressErrors": False,
        "grant": [
            {
                "vaultFolders": vaultFolders,
                "role": item["role"],
                "userPrincipalName": item["userPrincipalName"]
            }
            for item in get_response
            if item.get("userPrincipalName")
        ]
    }
    return payload


# Reads existing roles on vault's root folder or returns error thrown
def read_role_assignments(bespokeAkvName):
    
    try:
        response = requests.get(read_role_assignments_endpoint+bespokeAkvName, headers=headers, verify=False)
        
        # Orchestration started successfully
        if response.status_code==200:
            return response.json()
        
        else:
            return "-1 Error while reading bespoke vault roles"+str(response.status_code)+" "+str(response.content)
        
    except Exception as e:
        return "-1 Exception while starting create vault orchestration "+str(e)
    

# Starts the create role assignments orchestration or returns error thrown while starting orchestration
def start_create_role_assignments_orchestration(body):
    
    try:
        logging.info('Request body: %s',json.dumps(body))
        response = requests.post(create_role_assignments_endpoint, headers=headers, data=json.dumps(body), verify=False)
        
        # Orchestration started successfully
        if response.status_code==202:
            return response.json()['instanceId']
        
        # invalid upn
        elif response.status_code==400 and 'message' in response.json() and response.json()['message'].startswith("UserPrincipalName") and response.json()['message'].endswith("is not valid."):
            return "+3 "+response.json()['message']
        
        # upn not found
        elif response.status_code==404 and 'message' in response.json() and response.json()['message'].startswith("UserPrincipalName") and response.json()['message'].endswith("is not found."):
            return "+4 "+response.json()['message']
        
        # role already assigned for user
        elif response.status_code==400 and 'message' in response.json() and "already has role" in response.json()['message']:
            return "+5 "+response.json()['message']
        
        # spn not admin consented
        elif response.status_code==400 and 'message' in response.json() and response.json()['message'].startswith("Service principal") and response.json()['message'].endswith("required admin consent."):
            return "+6 "+response.json()['message']
        
        # empty grant
        elif response.status_code==400:
            return "-2 "+response.text

        # other failure
        else:
            return "-1 Error while starting create vault orchestration "+str(response.status_code)+" "+str(response.content)
        
    except Exception as e:
        return "-1 Exception while starting create vault orchestration "+str(e)
    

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


# Update vault results to final dump
def thread_safe_appender(current_vault_folder_role_assignment_result):
    global all_created_vaults, thread_lock
    
    # Acquire tread lock to write to global dataframe/output file
    thread_lock.acquire()
    all_created_vaults = pandas.concat([all_created_vaults, current_vault_folder_role_assignment_result], ignore_index=True)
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
            current_vault = shared_queue.get()

            # Increment counter in thread safe manner
            global total_processed
            thread_lock.acquire()
            total_processed += 1
            thread_lock.release()

            # Update Progress bar
            update_progress( int((total_processed / number_of_vaults_in_subscription)*100) , "vaults accessed: "+str(total_processed)+"          " )
            logging.info('Processing vault: %s',current_vault)

            current_vault_folder_role_assignment_status = pandas.DataFrame(columns = output_data_columns)
            setup_row = {col: current_vault.get(col, "") for col in current_vault_folder_role_assignment_status.columns}
            current_vault_folder_role_assignment_status = pandas.concat([current_vault_folder_role_assignment_status, pandas.DataFrame([setup_row])], ignore_index=True)

            # read bespoke vault roles
            bespoke_vault_role_assignments = read_role_assignments(current_vault['BespokeVault'])

            if not isinstance(bespoke_vault_role_assignments, list):
                logging.info('Unable to read roles for Bespoke vault %s due to %s',current_vault['BespokeVault'], bespoke_vault_role_assignments)
                current_vault_folder_role_assignment_status.at[0, 'OrchestrationResult'] = "Unable to read roles due to "+bespoke_vault_role_assignments
                thread_safe_appender(current_vault_folder_role_assignment_status)
                shared_queue.task_done()
            
            current_vaultFolders = [{"vaultName": current_vault['ManagedVault'], "folderName": current_vault['Folder']}]
            # convert role assignments received in response to request body for POST /roleassignments API call
            create_role_assignments_body = format_role_assignments(current_vaultFolders, bespoke_vault_role_assignments)
                
            # start orchestration to copy roles
            copy_role_assignments_orchestration = start_create_role_assignments_orchestration(create_role_assignments_body)
            invalid_upns = []
            not_found_ups = []
            already_assigned_roles = []
            spns_not_Admin_consented = []
            
            # if above API failed due to invalid upns then cycle till all invalid upns are removed (one by one due to api response limitation) 
            while copy_role_assignments_orchestration.startswith("+"):
                
                if copy_role_assignments_orchestration.startswith("+5"):
                    
                    current_invalid_upn = copy_role_assignments_orchestration.split("'")[1]
                    role_map = {"Manager": 1, "Reader": 2, "Operator": 3}
                    current_invalid_role = role_map.get(copy_role_assignments_orchestration.split("'")[3])
                    create_role_assignments_body["grant"] = [entry for entry in create_role_assignments_body["grant"] if not (entry["userPrincipalName"] == current_invalid_upn and entry["role"] == current_invalid_role)]
                    already_assigned_roles += [copy_role_assignments_orchestration.split("'")[3]+'-'+str(current_invalid_role)+'-'+current_invalid_upn]
                    
                    copy_role_assignments_orchestration = start_create_role_assignments_orchestration(create_role_assignments_body)
                
                else :
                    current_invalid_upn = copy_role_assignments_orchestration.split("'")[1]
                    # use entry.get("key") - if key is absent returns None instead of raising KeyError  
                    create_role_assignments_body["grant"] = [entry for entry in create_role_assignments_body["grant"] if entry["userPrincipalName"] != current_invalid_upn]
                    if copy_role_assignments_orchestration.startswith("+3"):
                        invalid_upns += [current_invalid_upn]
                    elif copy_role_assignments_orchestration.startswith("+4"):
                        not_found_ups += [current_invalid_upn]
                    elif copy_role_assignments_orchestration.startswith("+6"):
                        spns_not_Admin_consented += [current_invalid_upn]

                    copy_role_assignments_orchestration = start_create_role_assignments_orchestration(create_role_assignments_body)

            # log invalid upns for current bespoke vault
            current_vault_folder_role_assignment_status.at[0, 'InvalidUpns'] = ";".join(invalid_upns)
            current_vault_folder_role_assignment_status.at[0, 'UpnsNotFound'] = ";".join(not_found_ups)
            current_vault_folder_role_assignment_status.at[0, 'RoleAlreadyAssigned'] = ";".join(already_assigned_roles)
            current_vault_folder_role_assignment_status.at[0, 'SpnNotAdminConsented'] = ";".join(spns_not_Admin_consented)
            
            # failed due to other error
            if copy_role_assignments_orchestration.startswith("-"):
                logging.info('No role assignments creation orchestration started for CI and folder: %s %s due to %s',current_vault['ManagedVault'], current_vault['Folder'], copy_role_assignments_orchestration)
                if "Either 'Grant' or 'Revoke' is required." in copy_role_assignments_orchestration:
                    current_vault_folder_role_assignment_status.at[0, 'OrchestrationResult'] = "All roles already assigned on folder" 
                else:
                    current_vault_folder_role_assignment_status.at[0, 'OrchestrationResult'] = "Unable to start role creation due to "+copy_role_assignments_orchestration
                thread_safe_appender(current_vault_folder_role_assignment_status)
                shared_queue.task_done()
            
            # orchestration started, poll response
            else:    
                logging.info('Copy role assignments orchestration started for CI and folder: %s %s with orchestrationId: %s',current_vault['ManagedVault'], current_vault['Folder'], copy_role_assignments_orchestration)
                copy_role_assignments_orchestration_result = poll_orchestration_status(copy_role_assignments_orchestration)
                if isinstance(copy_role_assignments_orchestration_result, dict):
                    current_vault_folder_role_assignment_status.at[0, 'OrchestrationResult'] = copy_role_assignments_orchestration_result['customStatus']
                    thread_safe_appender(current_vault_folder_role_assignment_status)
                    shared_queue.task_done()
                else :
                    logging.info('Copy role assignments orchestration started for CI and folder: %s %s with error: %s',current_vault['ManagedVault'], current_vault['Folder'], copy_role_assignments_orchestration_result)
                    current_vault_folder_role_assignment_status.at[0, 'OrchestrationResult'] = copy_role_assignments_orchestration_result
                    thread_safe_appender(current_vault_folder_role_assignment_status)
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
