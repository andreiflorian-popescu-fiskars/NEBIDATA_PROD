# Databricks notebook source
def get_google_ads_accounts():
    """
    Return all Google Ads accounts that should be ingested

    For comments regarding account local currency, please see the project wiki.
    """
    return [
        {
            "description": "iittala.com",
            "region": "Denmark",
            "account_id": "124-098-4273",
            "local_currency": "EUR",
        },
        {
            "description": "iittala.fi",
            "region": "Finland",
            "account_id": "871-934-6490",
            "local_currency": "EUR",
        },
        {
            "description": "iittala.com",
            "region": "Germany",
            "account_id": "209-228-5936",
            "local_currency": "EUR",
        },
        {
            "description": "iittala.com",
            "region": "Netherlands",
            "account_id": "356-937-5551",
            "local_currency": "EUR",
        },
        {
            "description": "Iittala.com",
            "region": "Sweden",
            "account_id": "585-480-5025",
            "local_currency": "EUR",
        },
        {
            "description": "iittala.com",
            "region": "United Kingdom",
            "account_id": "217-596-6236",
            "local_currency": "EUR",
        },
        {
            "description": "iittala & arabia - Design Center",
            "region": "--",
            "account_id": "949-280-6100",
            "local_currency": "EUR",
        }
    ]

# COMMAND ----------

