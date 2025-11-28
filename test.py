from util_functions import *


if __name__ == "__main__":
    
    df_customer = pd.read_csv('testdata\OUT_PEPPOL_ID_INT-Customers V3..csv', sep=';')
    df_registration = pd.read_csv('testdata\OUT_PEPPOL_ID_INT-Registration numbers..csv', sep=';')

    env_type = 'TEST'
    legal_entity = 'BE01'

    df_transformed_cus = transform_input(df_customer, df_registration)
    df_peppol_input_cus = generate_peppol_input(df_transformed_cus, env_type, legal_entity)

    print(df_peppol_input_cus.head(20))
