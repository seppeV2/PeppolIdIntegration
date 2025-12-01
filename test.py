from util_functions import *
import pandas as pd
import os
import azure.functions as func
import logging
import time
import requests
import re
import threading

def PeppolIDIntegration(df_input):
    legal_entity = "BE01"
    env_type = "TEST"
    print(f"Legal Entity: {legal_entity}, Environment Type: {env_type}")

    try:
        
        print(f"Received {len(df_input)} rows to process")
        
        # Initialize result tracking
        results = []
        start_time = time.time()
        timeout_seconds = 10  # 4.5 minutes
        processed_count = 0
        
        # Process rows one by one with timeout check
        for idx, row in df_input.iterrows():
            # Check timeout every row
            if time.time() - start_time > timeout_seconds:
                print(f"Timeout reached after processing {processed_count} rows. {len(df_input) - processed_count} rows remaining.")
                break
            
            og_vat = row["TAXNUMBER"]
            print(f'Processing VAT {processed_count + 1}/{len(df_input)}: {og_vat}')
            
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
            
            print(df_results.head())
            print(f"Saved {len(df_results)} result rows to blob storage")
        
        # Check if there are remaining rows to process
        remaining_rows = len(df_input) - processed_count

        if remaining_rows > 0:
            print(f"Re-invoking function for {remaining_rows} remaining rows")
            
            # Get remaining DataFrame
            df_remaining = df_input.iloc[processed_count:]
            
            
            # Fire and forget - don't wait for response using threading
            threading.Thread(
                target=lambda: PeppolIDIntegration(df_remaining)
            ).start()
            
            print("function is finished")
            return
        else:
            print("All rows processed.")
            return
    
    except Exception as e:
        print(f"Error during processing: {e}")
        return

if __name__ == "__main__":
    
    df_customer = pd.read_csv('testdata/OUT_PEPPOL_ID_INT-Customers V3..csv', sep=';')
    df_registration = pd.read_csv('testdata/OUT_PEPPOL_ID_INT-Registration numbers..csv', sep=';')

    env_type = 'TEST'
    legal_entity = 'BE01'

    df_transformed_cus = transform_input(df_customer, df_registration)
    PeppolIDIntegration(df_transformed_cus)

