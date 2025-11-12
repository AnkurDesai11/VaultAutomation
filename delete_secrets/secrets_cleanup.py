##########################
##### WORKFLOW LOGIC #####
##########################

# Step 1: Read input list fo secrets and get list of all AzureSecretName (referred to by 'name' key)
# Step 2: Split the entire list into batches for better handling
# Step 3: For each batch: call the delete secrets API for each batch. Here if one or more secrets are invalid, filter them out and call the API again
# Step 4: Use the 'instanceId' created for previous step to check if orchestration was complete. Clean the orchestration results into output data format
# Step 5: Handle any filtered invalid secret names or or any failed orchrestration with approriate error messages. Repeat from Step 3 for all batches
# Step 7: Write output data to output file at specified location



import datetime, json, logging, pandas, requests, time, urllib3, re, sys

append_time = datetime.datetime.now().strftime("%d%b%Y_%H%M%S")
logging.basicConfig(filename=str("log"+append_time+".out"), format='%(asctime)s - %(levelname)s - %(message)s', datefmt='%m/%d/%Y %I:%M:%S %p', level=logging.DEBUG)


#########################################
##### USER INPUT AND VARIABLE SETUP #####
#########################################

access_token = input("Enter valid access token with permissions to delete secrets: ") or sys.argv[1] # First argument sys.argv[0] is always the script name, passed arguments start from index 1
input_file_path = input("OPTIONAL - Enter filepath to save output (absolute); DEFAULT - 'master_input_secrets_to_delete.csv' in the same location as script: ") or sys.argv[2] or "master_input_secrets_to_delete.csv"
output_file_path = input("OPTIONAL - Enter filepath to save output (absolute); DEFAULT - 'deleted_secrets_[timestamp].csv' in the same location as script: ") or "deleted_secrets_"+append_time+".csv"
environment = input("OPTIONAL - Enter environment (-uat, -stg, -dev); DEFAULT - "" for production") or "" #sys.argv[3] or ""
secrets_in_one_delete_api_call = input("OPTIONAL - Enter batch size for secrets to delete in single API call; DEFAULT - 700") or 700#sys.argv[4] or 700

secrets_in_one_delete_api_call =int(secrets_in_one_delete_api_call)

headers = {'authorization' : 'Bearer {}'.format(access_token), 'content-type' : 'application/json'}

# delete api endpoint
delete_secrets_endpoint = "https://xyz{}.xyz.com/api/secrets/list".format(environment)

# instance polling endpoint
poll_status_endpoint = "https://xyz{}.xyz.com/api/result/instance/".format(environment)

# Columns in output data
output_columns = ["account", "system", "systemTypeId", "name", "vault_name", "vault_owner_email", "isDeleted", "updatedById", "updated", "orchestration_status"]

# normalised columns
normalised_columns = ["account", "system", "systemTypeId", "name", "vault_name", "isDeleted", "updatedById", "updated"]

# input data
all_secrets_to_delete = pandas.read_csv(input_file_path, header=0, keep_default_na=False)

# Final Dump dataframe
all_deleted_secrets = pandas.DataFrame(columns = output_columns)

# Setup output file
all_deleted_secrets.to_csv(output_file_path, index=False)


urllib3.disable_warnings() # To suppress unverified https request warning


#################################
##### FUNCTION DECLARATIONS #####
#################################


# Starts the delete secrets orchestration or returns error thrown while starting orchestration
def start_delete_secrets_orchestration(secret_names):
    
    request_body = {"secretsNames": secret_names}
    try:
        response = requests.delete(delete_secrets_endpoint, headers=headers, data=json.dumps(request_body), verify=False)
        
        # Orchestration started successfully
        if response.status_code==202:
            return response.json()['instanceId']
        
        # One or more invalid secretNames
        elif response.status_code==404:
            return response.json()['message']
        
        # other failure
        else:
            return "Error while starting delete secret orchestration "+str(response.status_code)+" "+response.content
        
    except Exception as e:
        return "Exception while starting delete secret orchestration "+e.__str__()
    

# Checks for the status of the delete secret orchestration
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
                orchestration_result = pandas.json_normalize(response.json()['result'], sep='_', errors='ignore').reindex(columns=normalised_columns).fillna('')
                # Creating the dataframe for the output by merging input list using left join to get vault owner email
                with_vault_owners = orchestration_result.merge(all_secrets_to_delete[['name', 'vault_owner_email']], how='left', left_on='name', right_on='name')
                orchestration_result['vault_owner_email'] = with_vault_owners['vault_owner_email']
                orchestration_result['orchestration_status'] = response.json()['customStatus']
                return orchestration_result

            else:
                return json.dumps(response.json()) 
             
    except Exception as e:
        return "Exception while checking for orchestration status "+e.__str__()


# Creates the dataframe with all the final columns required in the output (filtering and filling empty columns)
def form_failed_secrets_df(failed_secrets_list, reason):
    failed_secrets = all_secrets_to_delete[all_secrets_to_delete['name'].isin(failed_secrets_list)]
    failed_secrets['isDeleted'] = "NA"
    failed_secrets['updatedById'] = "NA"
    failed_secrets['updated'] = "NA"
    failed_secrets['orchestration_status'] = reason
    return failed_secrets



#################################
##### MAIN THREAD EXECUTION #####
#################################


execution_start = datetime.datetime.now()
print("Script execution started at:", execution_start)
logging.info('Script execution started at: %s',execution_start)

all_secrets_array = all_secrets_to_delete['name'].values

list_secrets_batches = [all_secrets_array[i:i + secrets_in_one_delete_api_call] for i in range(0, len(all_secrets_array), secrets_in_one_delete_api_call)]

for i, batch in enumerate(list_secrets_batches):
    
    batch = batch.tolist()
    delete_secrets_orchestration_id = start_delete_secrets_orchestration(batch)
    
    # To track any secrets that are complained by API
    invalid_secrets = []

    # To track batch after secrets complained about by API are removed
    updated_batch = []
    
    invalid_reason = ""

    # Decision variable
    check_orchestration_status = None
    
    # Handle one or more invalid secret names
    if delete_secrets_orchestration_id.startswith("Provided"):
        invalid_reason = delete_secrets_orchestration_id
        secrets_pattern = re.compile(r"'([^']+)'")
        invalid_secrets = secrets_pattern.findall(delete_secrets_orchestration_id)
        updated_batch = [item for item in batch if item not in invalid_secrets]
        delete_secrets_orchestration_id = start_delete_secrets_orchestration(updated_batch)

    # Handle other API error / exception
    elif delete_secrets_orchestration_id.startswith("Error") or delete_secrets_orchestration_id.startswith("Exception"):
        # Note this overwrites the reson for already deleted secrets - need to fix
        invalid_secrets = batch
        invalid_reason = delete_secrets_orchestration_id
        check_orchestration_status = "not needed"
    
    # Poll for orchestration result only if it was started
    if check_orchestration_status is None:
        delete_orchestration_result = poll_orchestration_status(delete_secrets_orchestration_id)
        if type(delete_orchestration_result) == pandas.DataFrame:
            all_deleted_secrets = pandas.concat([all_deleted_secrets, delete_orchestration_result], ignore_index=True)
        else:
            failed_orchestration_poll_result = []
            if len(updated_batch) > 0:
                failed_orchestration_poll_result = form_failed_secrets_df(updated_batch, delete_orchestration_result)
            else:
                failed_orchestration_poll_result = form_failed_secrets_df(batch, delete_orchestration_result)
            all_deleted_secrets = pandas.concat([all_deleted_secrets, failed_orchestration_poll_result], ignore_index=True)
            
    # Handle invalid secret names
    if len(invalid_secrets) > 0:
        invalid_secrets_result = form_failed_secrets_df(invalid_secrets, invalid_reason)
        all_deleted_secrets = pandas.concat([all_deleted_secrets, invalid_secrets_result], ignore_index=True)

# Writes final output dataframe to output file
all_deleted_secrets.to_csv(output_file_path, index=False, header=False, mode='a')

execution_end = datetime.datetime.now()
print("\nScript execution completed at:", execution_end)
print("Total time taken for script execution:", (execution_end - execution_start))
logging.info('Script execution completed at: %s',execution_end)
logging.info('Total time taken for script execution: %s',(execution_end - execution_start))