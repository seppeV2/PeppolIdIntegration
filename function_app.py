import azure.functions as func
import logging
from util_functions import make_peppol_id_table, save_transformed_data, get_storage_clients, clean_up_masterdata
import pandas as pd
import os
app = func.FunctionApp()

#2711/0016

@app.route(route="PeppolIDIntegration/{Company}/{env_type}", auth_level=func.AuthLevel.FUNCTION, methods=["GET"])
def PeppolIDIntegration(req: func.HttpRequest) -> func.HttpResponse:

    try:        
        legal_entity = req.route_params.get('Company')
        env_type = req.route_params.get('env_type')
        logging.info(f"Legal Entity: {legal_entity}, Environment Type: {env_type}")

        use_connection_string = (os.getenv('useConnectionString') != None and str(os.getenv('useConnectionString')) == 'True')
        logging.info(f"Use Connection String: {use_connection_string}")

        container_client = get_storage_clients(connection_string=use_connection_string)
        logging.info("container client loaded")

        logging.info("Start transformation")
        goNogo, df_cus, df_vend = make_peppol_id_table(container_client, legal_entity, env_type)

        
        if not goNogo:
            clean_up_masterdata(container_client, f"{legal_entity}/FO_INPUT/")
            return func.HttpResponse(
            df_cus,
            status_code=500
        )

        else:

            # Combine df_cus and df_vend into one DataFrame
            df_combined = pd.concat([df_cus, df_vend], ignore_index=True)
            clean_up_masterdata(container_client, f"{legal_entity}/FO_INPUT/")

            
            return func.HttpResponse(
                df_combined.to_csv(index=False, sep=';', decimal='.', lineterminator='\r\n'),
                status_code=200
            )
        

    except Exception as e:
        clean_up_masterdata(container_client, f"{legal_entity}/FO_INPUT/")
        return func.HttpResponse(
            f"Unrecognized Trigger Error : {e}",
            status_code=500
        )
        
