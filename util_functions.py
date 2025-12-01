
import datetime
import os
from azure.identity import DefaultAzureCredential
from azure.storage.blob import BlobServiceClient 
import pandas as pd
from io import StringIO   
import logging
import requests
import xml.etree.ElementTree as ET
import re
import time


def clean_up_masterdata(container_client, path):
    blobs = container_client.walk_blobs(name_starts_with=path, delimiter="")
    for blob in blobs:
        filename = blobs.name.replace(path, "")
        if not filename.startswith("."):
            blob_client = container_client.get_blob_client(blob.name)
            blob_client.delete_blob()

def get_storage_clients(connection_string = False):
    
    if connection_string:
        conn_str = os.getenv("ContainerConnectionString")
        container = os.getenv("ContainerName")
        blob_service_client = BlobServiceClient.from_connection_string(conn_str)
        container_client = blob_service_client.get_container_client(container)
        return container_client
    
    else:
        account_url = os.getenv("StorageAccountURL")
        container = os.getenv("ContainerName")
        credential = DefaultAzureCredential() #for live with managed identity
        blob_service_client = BlobServiceClient(account_url=account_url, credential=credential)
        container_client = blob_service_client.get_container_client(container)
        return container_client

def load_input_data(container_client, legal_entity):

    df_customer = None
    df_registration = None

    for blob in container_client.list_blobs(name_starts_with=f"{legal_entity}/FO_INPUT/"):
        if "Customers" in blob.name:
            try:
                blob_customer = container_client.download_blob(blob.name).readall().decode('utf-8')
                df_customer = pd.read_csv(StringIO(blob_customer), sep=';')
                blob_client = container_client.get_blob_client(blob.name)
                blob_client.delete_blob()
            except:
                try:
                    blob_customer = container_client.download_blob(blob.name).readall().decode('windows-1252')
                    df_customer = pd.read_csv(StringIO(blob_customer), sep=';')
                    blob_client = container_client.get_blob_client(blob.name)
                    blob_client.delete_blob()
                except:
                    df_customer = None
            


        elif "Registration numbers" in blob.name:
            try:
                blob_registration = container_client.download_blob(blob.name).readall().decode('utf-8')
                df_registration = pd.read_csv(StringIO(blob_registration), sep=';')
                blob_client = container_client.get_blob_client(blob.name)
                blob_client.delete_blob()
            except:
                try:
                    blob_registration = container_client.download_blob(blob.name).readall().decode('windows-1252')
                    df_registration = pd.read_csv(StringIO(blob_registration), sep=';')
                    blob_client = container_client.get_blob_client(blob.name)
                    blob_client.delete_blob()
                except:
                    df_registration = None

    return df_customer, df_registration

def get_peppol_info(vat, _type):
    vat = re.sub(r'[^a-zA-Z0-9]', '', vat.replace("BTW", ""))
    peppol_endpoint = f"https://directory.peppol.eu/search/1.0/xml?q={vat}" if _type == "LIVE" else f"https://test-directory.peppol.eu/search/1.0/xml?q={vat}" 

    response = requests.get(peppol_endpoint)
    
    while response.status_code == 429:
        print("Rate limited, retrying...")
        response = requests.get(peppol_endpoint)
        time.sleep(0.2)

    try:
        root = ET.fromstring(response.text)
        match = root.find("match")
        if match is None:
            logging.info(f"No PEPPOL ID found for VAT: {vat}")
            return ["", ""]  # No <match> element means no result
        
        participant_id = match.findtext("participantID")
        logging.info(f"Found PEPPOL ID for VAT {vat}: {participant_id}")
        return participant_id.split(":")
    except ET.ParseError:
        # In case the XML is malformed or empty
        logging.warning(f"No PEPPOL ID found for VAT: {vat}")
        return ["", ""]
    
def transform_input(df_cus, df_registration):
    # This function is kept for compatibility; actual transformation is done in make_peppol_id_table
    customer_dict = make_customer_dict(df_cus)
    return make_customer_vat_table(customer_dict, df_registration)
      
def make_customer_dict(df_cus):

    df_cus = df_cus.dropna(subset=["PARTYNUMBER", "ADDRESSLOCATIONID", "CUSTOMERACCOUNT"])
    
    return {
        (row["PARTYNUMBER"], row["ADDRESSLOCATIONID"]): row["CUSTOMERACCOUNT"]
        for _, row in df_cus.iterrows()
    }

def make_customer_vat_table(customer_dict, df_registration):
    columns = ["CUSTOMERACCOUNT", "TAXNUMBER"]
    df_cus_vat = pd.DataFrame(columns=columns)
    for _, row in df_registration.iterrows():
        key = (row["PARTYNUMBER"], row["LOCATIONID"])
        try:
            cust_account = customer_dict[key]
            if cust_account in df_cus_vat["CUSTOMERACCOUNT"].values:
                if row['LEGISLATIONTYPE'] == 'TAXID':
                    df_cus_vat.loc[df_cus_vat['CUSTOMERACCOUNT'] == cust_account, 'TAXNUMBER'] = row["REGISTRATIONNUMBER"]
                else:
                    continue
            else:
                tax_number = row["REGISTRATIONNUMBER"] 
                df_cus_vat.loc[len(df_cus_vat)] = [cust_account, tax_number]
        except KeyError:
            continue

    return df_cus_vat

def generate_peppol_input(df, _type, LE):    
    new_columns = ["TABLENAME","TABLEFIELDNAME","TABLEFIELDVALUE","TYPE","TABLEDATAAREAID","VALUE"]
    new_df = pd.DataFrame(columns=new_columns)

    for _, row in df.iterrows():
        og_vat = row["TAXNUMBER"]
        print(f'search for VAT: {og_vat}')
        [peppol_type, peppol_id] = get_peppol_info(og_vat, _type)
        if peppol_type == "" or peppol_id == "":
            [peppol_type, peppol_id] = get_peppol_info(re.sub(r"\D", "", og_vat), _type)

        if peppol_type != "" and  peppol_id != "":
            peppol_id_row = ["CustTable", "AccountNum", row["CUSTOMERACCOUNT"], "CustomerEndpoint", LE, peppol_id]
            peppol_type_row = ["CustTable", "AccountNum", row["CUSTOMERACCOUNT"], "CustomerEndpointType", LE, peppol_type]

            new_df.loc[len(new_df)] = peppol_id_row
            new_df.loc[len(new_df)] = peppol_type_row

    return new_df




def save_transformed_data(out_container_client, df, company):
    
    csv_buffer = StringIO()
    df.to_csv(csv_buffer, index=False, sep=';', decimal='.', lineterminator='\r\n')
    out_container_client.upload_blob(name=f'peppol_id/{company}/output_regId{datetime.datetime.now().strftime("%Y%m%d%H%M%S")}.csv', data=csv_buffer.getvalue(), overwrite=True)


async def batch_run(env_type, legal_entity, req):

    use_connection_string = (os.getenv('useConnectionString') != None and str(os.getenv('useConnectionString')) == 'True')
    logging.info(f"Use Connection String: {use_connection_string}")

    container_client = get_storage_clients(connection_string=use_connection_string)
    logging.info("container client loaded")

    payload = req.get_body().decode('utf-8')
    df = pd.read_csv(StringIO(payload), sep=';')

    transformed_df = generate_peppol_input(df, env_type, legal_entity)

    save_transformed_data(container_client, transformed_df, legal_entity)


