
#old
from io import StringIO
import logging
import pandas as pd

def transform_input_data(customers_df, vendors_df, postal_df, regs_df):

    # === STEP 2: Filter registration numbers ===
    # Keep only VAT or Enterprise number
    regs_df = regs_df[
        regs_df["TAXREGSTRATIONTYPE"].isin(["VAT", "Enterprise number"])
    ]

    # === STEP 3: Deduplicate so each LOCATIONID appears only once ===
    # Priority: VAT > Enterprise number
    regs_df = (
        regs_df.sort_values(
            by=["LOCATIONID", "TAXREGSTRATIONTYPE"],
            key=lambda col: col.eq("VAT"),
            ascending=False
        )
        .drop_duplicates(subset="LOCATIONID", keep="first")
    )

    # === STEP 4: Keep only the primary address per party ===
    postal_primary = postal_df[postal_df["ISPRIMARY"].str.lower() == "yes"]

    # === STEP 5: Merge primary addresses with registration numbers ===
    party_reg = pd.merge(
        postal_primary,
        regs_df,
        on="LOCATIONID",
        how="left",
        suffixes=("_POSTAL", "_REG")
    )

    ## customers

    # === STEP 6: Merge with customers ===
    merged_df = pd.merge(
        customers_df,
        party_reg,
        left_on="PARTYNUMBER",  # from customers
        right_on="PARTYNUMBER_POSTAL",  # from postal after merge
        how="left",
        suffixes=("_CUST", "_PARTY")
    )

    # === STEP 7: Compute TAXNUMBER ===
    # If TAXEXEMPT (or similar) exists, use that; else take REGISTRATIONNUMBER
    tax_exempt_col = next((c for c in merged_df.columns if "TAX" in c and "EXEMPT" in c), None)

    if tax_exempt_col:
        merged_df["TAXNUMBER"] = merged_df.apply(
            lambda r: r[tax_exempt_col]
            if pd.notna(r[tax_exempt_col]) and str(r[tax_exempt_col]).strip() != ""
            else r.get("REGISTRATIONNUMBER", None),
            axis=1,
        )
    else:
        merged_df["TAXNUMBER"] = merged_df["REGISTRATIONNUMBER"]

    # === STEP 8: Final two columns ===
    customer_col = next((c for c in merged_df.columns if "CUSTOMER" in c and "ACCOUNT" in c), "CUSTOMERACCOUNTNUMBER")
    result_cus = merged_df[[customer_col, "TAXNUMBER"]].copy()

    ## vendors

    # === STEP 8: Merge with vendors ===
    merged_df = pd.merge(
        vendors_df,
        party_reg,
        left_on="VENDORPARTYNUMBER",  # from vendors
        right_on="PARTYNUMBER_POSTAL",  # from postal after merge
        how="left",
        suffixes=("_VEND", "_PARTY")
    )

    # === STEP 9: Compute TAXNUMBER ===
    # If TAXEXEMPT (or similar) exists, use that; else take REGISTRATIONNUMBER
    tax_exempt_col = next((c for c in merged_df.columns if "TAX" in c and "EXEMPT" in c), None)

    if tax_exempt_col:
        merged_df["TAXNUMBER"] = merged_df.apply(
            lambda r: r[tax_exempt_col]
            if pd.notna(r[tax_exempt_col]) and str(r[tax_exempt_col]).strip() != ""
            else r.get("REGISTRATIONNUMBER", None),
            axis=1,
        )
    else:
        merged_df["TAXNUMBER"] = merged_df["REGISTRATIONNUMBER"]

    # === STEP 10: Final two columns ===
    vend_col = next((c for c in merged_df.columns if "VENDOR" in c and "ACCOUNT" in c), "VENDORACCOUNTNUMBER")
    result_vend = merged_df[[vend_col, "TAXNUMBER"]].copy()

    return result_cus.loc[result_cus["TAXNUMBER"].notna()], result_vend.loc[result_vend["TAXNUMBER"].notna()]

def save_file_based_on_str(container_client, body :str, path: str, file_name: str):

    container_client.upload_blob(name=f"{path}/{file_name}", data=body, overwrite=True)    
    logging.info(f"Saved file {file_name} to input container on location {path}/{file_name}")

def save_transformed_data(out_container_client, df, filename):
    
    csv_buffer = StringIO()
    df.to_csv(csv_buffer, index=False, sep=';', decimal='.', lineterminator='\r\n')
    out_container_client.upload_blob(name=f'peppol_id_import/{filename}', data=csv_buffer.getvalue(), overwrite=True)