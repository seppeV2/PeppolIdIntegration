from io import StringIO
import azure.functions as func
import logging
import asyncio
import time
import requests
import re
from util_functions import load_input_data, get_storage_clients, transform_input, batch_run, get_peppol_info, save_transformed_data
import pandas as pd
import os
import threading

app = func.FunctionApp()

#2911/1611


@app.route(route="PeppolIDIntegrationOrchestrator/{Company}/{env_type}", auth_level=func.AuthLevel.FUNCTION, methods=["POST"])
def PeppolIDIntegrationOrchestrator(req: func.HttpRequest) -> func.HttpResponse:

    legal_entity = req.route_params.get('Company')
    env_type = req.route_params.get('env_type')
    logging.info(f"Legal Entity: {legal_entity}, Environment Type: {env_type}")

    # Validation checks
    checks = {
        "legal_entity": legal_entity,
        "env_type": env_type,
        "useConnectionString": os.getenv('useConnectionString'),
        "ContainerName": os.getenv('ContainerName'),
        "FunctionEndpoint": os.getenv('FunctionEndpoint'),
        "WORKER_FUNCTION_KEY": os.getenv('WORKER_FUNCTION_KEY', '(not set)'),
    }
    
    # Check storage connection
    use_connection_string = (os.getenv('useConnectionString') != None and str(os.getenv('useConnectionString')) == 'True')
    if use_connection_string:
        checks["ContainerConnectionString"] = "***" if os.getenv('ContainerConnectionString') else "(missing)"
    else:
        checks["StorageAccountURL"] = os.getenv('StorageAccountURL', '(missing)')
    
    # Log all checks
    logging.info(f"Configuration checks: {checks}")
    
    # Validate required variables
    missing_vars = []
    if not os.getenv('ContainerName'):
        missing_vars.append('ContainerName')
    if not os.getenv('FunctionEndpoint'):
        missing_vars.append('FunctionEndpoint')
    if not os.getenv('WORKER_FUNCTION_KEY'):
        missing_vars.append('WORKER_FUNCTION_KEY')
    
    if use_connection_string:
        if not os.getenv('ContainerConnectionString'):
            missing_vars.append('ContainerConnectionString')
    else:
        if not os.getenv('StorageAccountURL'):
            missing_vars.append('StorageAccountURL')
    
    if missing_vars:
        error_msg = f"Missing required environment variables: {', '.join(missing_vars)}"
        logging.error(error_msg)
        return func.HttpResponse(
            status_code=500,
            body=error_msg
        )
    
    # Try to connect to storage
    try:
        container_client = get_storage_clients(connection_string=use_connection_string)
        logging.info("Container client loaded successfully")
    except Exception as e:
        error_msg = f"Failed to connect to storage: {str(e)}"
        logging.error(error_msg)
        return func.HttpResponse(
            status_code=500,
            body=error_msg
        )

    # Load and validate input files
    try:
        df_customer, df_registration = load_input_data(container_client, legal_entity)
        if any(df is None for df in [df_customer, df_registration]):
            error_msg = f"One or more input files are missing for legal entity: {legal_entity}"
            logging.error(error_msg)
            return func.HttpResponse(
                status_code=500,
                body=error_msg
            )
        logging.info(f"Loaded customer file: {len(df_customer)} rows, registration file: {len(df_registration)} rows")
    except Exception as e:
        error_msg = f"Failed to load input data: {str(e)}"
        logging.error(error_msg)
        return func.HttpResponse(
            status_code=500,
            body=error_msg
        )
    
    # Transform input data
    try:
        df_transformed_cus = transform_input(df_customer, df_registration)
        logging.info(f"Transformed data: {len(df_transformed_cus)} rows")
    except Exception as e:
        error_msg = f"Failed to transform data: {str(e)}"
        logging.error(error_msg)
        return func.HttpResponse(
            status_code=500,
            body=error_msg
        )
    
    # Prepare to call PeppolIDIntegration for the first time
    function_key = os.getenv("WORKER_FUNCTION_KEY", "")
    function_endpoint = f'{os.getenv("FunctionEndpoint")}/PeppolIDIntegration/{legal_entity}/{env_type}'
    if function_key:
        function_endpoint += f'?code={function_key}'
    
    logging.info(f"Worker endpoint prepared (without key): {os.getenv('FunctionEndpoint')}/PeppolIDIntegration/{legal_entity}/{env_type}")
    
    # Convert DataFrame to CSV payload
    try:
        buffer = StringIO()
        df_transformed_cus.to_csv(buffer, index=False, sep=';', decimal='.', lineterminator='\r\n')
        payload = buffer.getvalue()
        logging.info(f"Payload prepared: {len(payload)} bytes")
    except Exception as e:
        error_msg = f"Failed to prepare payload: {str(e)}"
        logging.error(error_msg)
        return func.HttpResponse(
            status_code=500,
            body=error_msg
        )
    
    # Fire and forget - trigger processing without waiting
    def call_worker():
        try:
            logging.info(f"Calling worker endpoint: {function_endpoint[:50]}...")
            response = requests.post(function_endpoint, data=payload, timeout=30)
            response.raise_for_status()
            logging.info(f"Worker called successfully: {response.status_code}")
        except Exception as e:
            logging.error(f"Failed to call worker in thread: {str(e)}")
    
    try:
        threading.Thread(target=call_worker, daemon=False).start()
        
        success_msg = f"Processing initiated for {len(df_transformed_cus)} rows. Configuration: useConnectionString={use_connection_string}, endpoint={os.getenv('FunctionEndpoint')}\nchecks={checks}"
        logging.info(success_msg)
        
        return func.HttpResponse(
            status_code=200,
            body=success_msg
        )
    except Exception as e:
        error_msg = f"Failed to start thread: {str(e)}"
        logging.error(error_msg)
        return func.HttpResponse(
            status_code=500,
            body=error_msg
        )


@app.route(route="PeppolIDIntegration/{Company}/{env_type}", auth_level=func.AuthLevel.FUNCTION, methods=["POST"])
async def PeppolIDIntegration(req: func.HttpRequest) -> func.HttpResponse:
    
    legal_entity = req.route_params.get('Company')
    env_type = req.route_params.get('env_type')
    logging.info(f"Legal Entity: {legal_entity}, Environment Type: {env_type}")

    # Parse incoming DataFrame first to validate
    try:
        payload = req.get_body().decode('utf-8')
        df_input = pd.read_csv(StringIO(payload), sep=';')
        logging.info(f"Received {len(df_input)} rows to process")
    except Exception as e:
        logging.error(f"Failed to parse input: {str(e)}")
        return func.HttpResponse(
            status_code=400,
            body=f"Invalid input data: {str(e)}"
        )
    
    # Process in background thread
    def process_batch():
        try:
            # Load configuration
            use_connection_string = (os.getenv('useConnectionString') != None and str(os.getenv('useConnectionString')) == 'True')
            container_client = get_storage_clients(connection_string=use_connection_string)
            
            # Initialize result tracking
            results = []
            start_time = time.time()
            timeout_seconds = 270  # 4.5 minutes
            processed_count = 0
            
            # Process rows one by one with timeout check
            for idx, row in df_input.iterrows():
                # Check timeout every row
                if time.time() - start_time > timeout_seconds:
                    logging.warning(f"Timeout reached after processing {processed_count} rows. {len(df_input) - processed_count} rows remaining.")
                    break
                
                og_vat = row["TAXNUMBER"]
                logging.info(f'Processing VAT {processed_count + 1}/{len(df_input)}: {og_vat}')
                
                # Get Peppol info
                peppol_type, peppol_id = get_peppol_info(og_vat, env_type)
                if peppol_type == "" or peppol_id == "":
                    peppol_type, peppol_id = get_peppol_info(re.sub(r"\D", "", og_vat), env_type)
                
                # Add results if found
                if peppol_type != "" and peppol_id != "":
                    results.append(["CustTable", "AccountNum", row["CUSTOMERACCOUNT"], "CustomerEndpoint", legal_entity, peppol_id])
                    results.append(["CustTable", "AccountNum", row["CUSTOMERACCOUNT"], "CustomerEndpointType", legal_entity, peppol_type])
                
                processed_count += 1
            
            # Save processed results to blob storage
            if results:
                columns = ["TABLENAME","TABLEFIELDNAME","TABLEFIELDVALUE","TYPE","TABLEDATAAREAID","VALUE"]
                df_results = pd.DataFrame(results, columns=columns)
                save_transformed_data(container_client, df_results, legal_entity)
                logging.info(f"Saved {len(df_results)} result rows to blob storage")
            
            # Check if there are remaining rows to process
            remaining_rows = len(df_input) - processed_count
            if remaining_rows > 0:
                logging.info(f"Re-invoking function for {remaining_rows} remaining rows")
                
                # Get remaining DataFrame
                df_remaining = df_input.iloc[processed_count:]
                
                # Prepare recursive call
                function_key = os.getenv("WORKER_FUNCTION_KEY", "")
                function_endpoint = f'{os.getenv("FunctionEndpoint")}/PeppolIDIntegration/{legal_entity}/{env_type}'
                if function_key:
                    function_endpoint += f'?code={function_key}'
                
                # Send remaining data to self
                buffer = StringIO()
                df_remaining.to_csv(buffer, index=False, sep=';', decimal='.', lineterminator='\r\n')
                remaining_payload = buffer.getvalue()
                
                # Fire and forget - don't wait for response using threading
                def call_self():
                    try:
                        logging.info(f"Recursively calling self for {remaining_rows} rows")
                        response = requests.post(function_endpoint, data=remaining_payload, timeout=30)
                        response.raise_for_status()
                        logging.info(f"Recursive call successful: {response.status_code}")
                    except Exception as e:
                        logging.error(f"Failed recursive call: {str(e)}")
                
                threading.Thread(target=call_self, daemon=False).start()
            else:
                logging.info("All rows processed successfully")
        
        except Exception as e:
            logging.error(f"Error in background processing: {str(e)}")
    
    # Start background processing
    threading.Thread(target=process_batch, daemon=False).start()
    
    # Return immediately
    return func.HttpResponse(
        status_code=202,
        body=f"Processing started for {len(df_input)} rows."
    )

    
        
@app.route(route="PeppolIDIntegrationGetFiles/{Company}", auth_level=func.AuthLevel.FUNCTION, methods=["GET"])
def PeppolIDIntegrationGetFiles(req: func.HttpRequest) -> func.HttpResponse:
    try:
        legal_entity = req.route_params.get('Company')
        logging.info(f"Legal Entity: {legal_entity}")

        use_connection_string = (os.getenv('useConnectionString') != None and str(os.getenv('useConnectionString')) == 'True')
        container_client = get_storage_clients(connection_string=use_connection_string)
        logging.info("container client loaded")

        df_full = pd.DataFrame(columns=["TABLENAME","TABLEFIELDNAME","TABLEFIELDVALUE","TYPE","TABLEDATAAREAID","VALUE"])

        for blob in container_client.list_blobs(name_starts_with=f'peppol_id/{legal_entity}/'):
            logging.info(f"Found blob: {blob.name}")

            blob_client = container_client.get_blob_client(blob)
            stream = blob_client.download_blob()
            df_blob = pd.read_csv(StringIO(stream.content_as_text()), sep=';')
            df_full = pd.concat([df_full, df_blob], ignore_index=True)

            blob_client.delete_blob()
            logging.info(f"Deleted blob: {blob.name}")
        
        return func.HttpResponse(
            status_code=200,
            body=df_full.to_csv(index=False, sep=';', decimal='.', lineterminator='\r\n')
        )


    except Exception as e:
        logging.error(f"Error in PeppolIDIntegrationGetFiles: {str(e)}")
        return func.HttpResponse(
            status_code=500,
            body=f"An error occurred: {str(e)}"
        )
