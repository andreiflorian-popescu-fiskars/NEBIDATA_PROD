# Databricks notebook source
# MAGIC %md 
# MAGIC **1. Read tables**

# COMMAND ----------

basket = spark.read.format('csv').options(header='true', inferSchema='true', delimiter = ';').load("dbfs:/mnt/dl1/basket.txt")
contact = spark.read.format('csv').options(header='true', inferSchema='true', delimiter = ';').load("dbfs:/mnt/dl1/contact.txt")
email = spark.read.format('csv').options(header='true', inferSchema='true', delimiter = ';').load("dbfs:/mnt/dl1/email.txt")
basket_product = spark.read.format('csv').options(header='true', inferSchema='true', delimiter = ';').load("dbfs:/mnt/dl1/Basket_Product__c.txt")
product_metadata = spark.read.format('csv').options(header='true', inferSchema='true', delimiter = ';').load("dbfs:/mnt/dl1/Product_Metadata__c.txt")
channel = spark.read.format('csv').options(header='true', inferSchema='true', delimiter = ';').load("dbfs:/mnt/dl1/Channel__c.txt")

# COMMAND ----------

basket.createOrReplaceTempView("df_basket")
contact.createOrReplaceTempView("df_contact")
email.createOrReplaceTempView("df_email")
basket_product.createOrReplaceTempView("df_basket_product")
product_metadata.createOrReplaceTempView("df_product_metadata")
channel.createOrReplaceTempView("df_channel")

# COMMAND ----------

# MAGIC %md **2. Basic table processing**

# COMMAND ----------

df_basket = spark.sql("select b.ID as basket_id, b.CurrencyIsoCode as basket_currency, b.Date__c as basket_created_date, b.Channel_Name__c as channel_name, b.Channel__c as channel, b.Purchase_Value__c as purchase_value, b.Voucher_Amount_Used__c as voucher_amount_used, b.Purchase_Sum__c as purchase_sum, b.Channel_Type__c as channel_type, b.Analytic_Id as analytic_id, b.Basket_type__c, e.exchange_rate from df_basket b join exchange_rate e on b.CurrencyIsoCode = e.currency WHERE b.Basket_type__c = 'Purchased'")

df_basket2 = df_basket.withColumn('purchase_sum_eur', df_basket['purchase_sum']/df_basket['exchange_rate'])

df_basket2.createOrReplaceTempView("df_basket")

# COMMAND ----------

# MAGIC %md **2.2. Convert basket product revenues to EUR**

# COMMAND ----------

df_basket_product = spark.sql("SELECT b.ID AS basket_product_id, b.CurrencyIsoCode AS basket_product_currency, b.CreatedDate AS basket_product_created_date, b.Basket__c AS basket_id, b.Product_Metadata__c AS product_metadata, b.Value__c AS value, b.Amount__c AS quantity, b.Product_Line__c AS product_line, e.exchange_rate FROM df_basket_product b JOIN exchange_rate e ON b.CurrencyIsoCode = e.currency")
df_basket_product2 = df_basket_product.withColumn('value_eur', df_basket_product['value']/df_basket_product['exchange_rate'])
df_basket_product2.createOrReplaceTempView("df_basket_product")

# COMMAND ----------

# MAGIC %md 
# MAGIC **2.3. Process contact table (age_group, membership_length)**

# COMMAND ----------

df_contact2 = spark.sql("SELECT c.Analytic_Id as analytic_id, c.MailingCity as mailing_city, c.MailingPostalCode AS postal_code, c.Country__c AS country, c.HasOptedOutOfEmail, c.CreatedDate AS contact_created_date, c.Control_Group__c AS control_group, c.Gender__c AS gender, c.Registration_Channel__c, c.Signed_Date__c AS registration_date, c.Registration_Channel_Type__c AS registration_channel_type, c.Marketing_Program__c AS marketing_program, a.age_range, ch.Channel_Name__c AS registration_store_name, ch.City__c AS registration_city, ch.Country__c AS registration_store_country FROM df_contact c LEFT JOIN age_group_csv a ON c.age_group = a.age_group JOIN df_channel AS ch ON c.Registration_Channel__c = ch.Id WHERE c.Marketing_Program__c = 'MyIittala'")

# COMMAND ----------

from pyspark.sql.functions import to_timestamp
df_contact2 = df_contact2.withColumn("registration_date", to_timestamp(df_contact2.registration_date, 'yyyy-MM-dd HH:mm:ss').alias('dt'))

# COMMAND ----------

from pyspark.sql.functions import *
df_contact2 = df_contact2.withColumn("membership_length", 
              datediff(current_date(),
                       col("registration_date")
                        ))
df_contact2 = df_contact2.filter((col('registration_date')> '2005-01-01')).filter((col('registration_date')< '2025-01-01'))

# COMMAND ----------

from pyspark.sql.functions import col
df_contact2 = df_contact2.withColumn(
              "Country",
              when(col("country").isin('Austria', 'Belgium', 'Bulgaria', 'Czech Republic', 'Denmark', 'Estonia', 'Finland', 'France', 'Germany', 'Greece', 'Hungary', 'Ireland', 'Italy', 'Latvia', 'Lithuania', 'Luxembourg', 'Malta', 'Netherlands', 'Norway', 'Poland', 'Portugal', 'Romania', 'Slovakia', 'Slovenia', 'Spain', 'Sweden', 'Switzerland', 'United Kingdom'),
                   col("country")
                  ).otherwise("Other"))

# COMMAND ----------

df_contact2.createOrReplaceTempView("df_contact")

# COMMAND ----------

# MAGIC %md **3. Get information to contact table**

# COMMAND ----------

# MAGIC %md **3.1. Get multichannel customer labels (people who buy both online and at stores)**

# COMMAND ----------

online_buyer = spark.sql("SELECT DISTINCT analytic_id, channel_type FROM df_basket WHERE channel_type = 'E-COMMERCE' OR channel_type = 'WEBSTORES'")
online_buyer= online_buyer.withColumn("online_buyer", lit(True))
online_buyer.count()

# COMMAND ----------

from pyspark.sql.functions import lit
store_buyer = spark.sql("SELECT DISTINCT analytic_id, channel_type FROM df_basket WHERE channel_type != 'E-COMMERCE' AND channel_type !='WEBSTORES'")
store_buyer.select('channel_type').distinct().show()
store_buyer= store_buyer.withColumn("store_buyer", lit(True))
store_buyer.count()

# COMMAND ----------

#Change column names
df_contact2 = df_contact2.selectExpr("analytic_id", "mailing_city as consumer_city", "postal_code as consumer_postcode", "Country as consumer_country", "HasOptedOutOfEmail", "contact_created_date", "control_group", "gender", "Registration_Channel__c as registration_channel", "registration_date", "registration_channel_type", "marketing_program", "age_range", "registration_store_name", "registration_city as registration_store_city", "registration_store_country", "membership_length")
df_contact2.columns

# COMMAND ----------

from pyspark.sql import functions as f
df_contact3 = df_contact2.alias("c").join(store_buyer.alias("b"), df_contact2.analytic_id == store_buyer.analytic_id, "left_outer").select("c.analytic_id", "c.consumer_city", "c.consumer_postcode", "c.consumer_country", "c.HasOptedOutOfEmail", "c.contact_created_date", "c.control_group", "c.gender", "c.registration_channel", "c.registration_date", "c.registration_channel_type", "c.marketing_program", "c.age_range", "c.registration_store_name", "c.registration_store_city", "c.registration_store_country", "c.membership_length", "b.store_buyer")

df_contact3 = df_contact3.alias("c").join(online_buyer.alias("b"), df_contact3.analytic_id == online_buyer.analytic_id, "left_outer").select("c.analytic_id", "c.consumer_city", "c.consumer_postcode", "c.consumer_country", "c.HasOptedOutOfEmail", "c.contact_created_date", "c.control_group", "c.gender", "c.registration_channel", "c.registration_date", "c.registration_channel_type", "c.marketing_program", "c.age_range", "c.registration_store_name", "c.registration_store_city", "c.registration_store_country", "c.membership_length", "c.store_buyer", "b.online_buyer")

df_contact3 = df_contact3.withColumn('multiple_channel_buyer', f.when((f.col('store_buyer')==True) & (f.col('online_buyer')==True),True).otherwise(False))

# COMMAND ----------

# MAGIC %md **3.2. Get churn date, churn label(active/churn)**

# COMMAND ----------

df_basket2 = df_basket2.withColumn("basket_created_date", to_timestamp(df_basket2.basket_created_date, 'yyyy-MM-dd HH:mm:ss').alias('dt'))
df_basket2.createOrReplaceTempView("df_basket")

lookup_table = spark.sql("select Analytic_Id, max(basket_created_date) as last_purchase_date from df_basket group by Analytic_Id ")
lookup_table.show()

# COMMAND ----------

from pyspark.sql import functions as f
reference_date = f.date_add(f.current_date(), -365)
lookup_table = lookup_table.withColumn('churn_status', f.when(f.col('last_purchase_date') > reference_date, "Active").otherwise("Churn"))
lookup_table = lookup_table.withColumn('churn_date', f.date_add(lookup_table.last_purchase_date, 365))
lookup_table = lookup_table.withColumn('churn_date_final', f.when(f.col('churn_date') <f.current_date(), f.col('churn_date')))
lookup_table.show()

# COMMAND ----------

lookup_table.createOrReplaceTempView("df_lookup")

# COMMAND ----------

contact_churn = df_contact3.alias("c").join(lookup_table.alias("b"), df_contact3.analytic_id == lookup_table.Analytic_Id, "left_outer").select("c.analytic_id", "c.consumer_city", "c.consumer_postcode", "c.consumer_country", "c.HasOptedOutOfEmail", "c.contact_created_date", "c.control_group", "c.gender", "c.registration_channel", "c.registration_date", "c.registration_channel_type", "c.marketing_program", "c.age_range", "c.registration_store_name", "c.registration_store_city", "c.registration_store_country", "c.membership_length", "c.store_buyer", "c.online_buyer", "multiple_channel_buyer", "b.last_purchase_date", "b.churn_status", "b.churn_date", "b.churn_date_final")

# COMMAND ----------

contact_churn = contact_churn.withColumn("contact_created_date", to_timestamp(contact_churn.contact_created_date, 'yyyy-MM-dd HH:mm:ss').alias('dt'))
contact_churn = contact_churn.withColumn("churn_date", to_timestamp(contact_churn.churn_date, 'yyyy-MM-dd HH:mm:ss').alias('dt'))
contact_churn = contact_churn.withColumn("last_purchase_date", to_timestamp(contact_churn.last_purchase_date, 'yyyy-MM-dd HH:mm:ss').alias('dt'))
contact_churn = contact_churn.withColumn("churn_date_final", to_timestamp(contact_churn.churn_date_final, 'yyyy-MM-dd HH:mm:ss').alias('dt'))
contact_churn.printSchema()

# COMMAND ----------

reference_date = f.date_add(f.current_date(), -365)

contact_churn = contact_churn.withColumn('churn_status_final', f.when(
                f.col("churn_status").isin("Active", "Churn"), f.col("churn_status"))
                .when(
                  f.col('registration_date') > reference_date, "Active").otherwise("Churn")
                                        )                         
  
contact_churn = contact_churn.fillna("Churn", subset=['churn_status_final'])

# COMMAND ----------

contact_churn = contact_churn.selectExpr("analytic_id", "consumer_city", "consumer_postcode", "consumer_country",
                                         "HasOptedOutOfEmail", "contact_created_date", "control_group", "gender",
                                         "registration_channel", "registration_date", "registration_channel_type",
                                         "marketing_program", "age_range", "registration_store_name", "registration_store_city",
                                         "registration_store_country", "membership_length", "store_buyer", "online_buyer", "multiple_channel_buyer",
                                         "last_purchase_date", "churn_date", "churn_date_final", "churn_status_final as churn_status")

# COMMAND ----------

# MAGIC %md **3.3. Email Reading Activity**

# COMMAND ----------

#convert email_date to Date
email2 = email.withColumn("CreatedDate", to_timestamp(email.CreatedDate, 'yyyy-MM-dd HH:mm:ss').alias('dt'))
email2 = email2.withColumn("et4ae5__DateOpened__c", to_timestamp(email2.et4ae5__DateOpened__c, 'yyyy-MM-dd HH:mm:ss').alias('dt'))
email2.createOrReplaceTempView("df_email")

reading = spark.sql("select Analytic_Id, max(et4ae5__DateOpened__c) as last_read from df_email group by Analytic_Id ")
reading = reading.withColumn("num_days", f.datediff(f.current_date(),f.col("last_read")))
reading = reading.withColumn('reading_activity', f.when(f.col('num_days') <= 30, "AU30").when((f.col('num_days') <=90) & (f.col('num_days') >30), "AU90").when((f.col('num_days') <=180) & (f.col('num_days') >90), "AU180").when((f.col('num_days') <=360) & (f.col('num_days') >180), "AU360").otherwise("Non-reader"))
reading.show()

# COMMAND ----------

consumer = contact_churn.alias("c").join(reading.alias("b"), contact_churn.analytic_id == reading.Analytic_Id, "left_outer").select("c.analytic_id", "c.consumer_city", "c.consumer_postcode","c.consumer_country", "c.HasOptedOutOfEmail", "c.contact_created_date", "c.control_group", "c.gender", "c.registration_channel", "c.registration_date", "c.registration_channel_type", "c.marketing_program", "c.age_range", "c.registration_store_name", "c.registration_store_city", "c.registration_store_country", "c.membership_length", "c.store_buyer", "c.online_buyer", "c.multiple_channel_buyer", "c.last_purchase_date", "c.churn_status", "c.churn_date", "c.churn_date_final", "b.last_read", "b.num_days", "b.reading_activity")
consumer = consumer.fillna("Non-reader", subset=['reading_activity'])
consumer = consumer.fillna(10000, subset=['num_days'])

# COMMAND ----------

# MAGIC %md **3.3.1. Email reading activity 30 days ago**

# COMMAND ----------

email2_temp = email2.filter(f.col('CreatedDate')<f.date_sub(f.current_date(),30))
email2_temp.createOrReplaceTempView("df_email2_temp")
reading_temp = spark.sql("SELECT Analytic_Id, MAX(et4ae5__DateOpened__c) AS last_read FROM df_email2_temp GROUP BY Analytic_Id ")
reading_temp = reading_temp.withColumn("num_days_30", f.datediff(f.date_sub(f.current_date(),30),f.col("last_read")))

# COMMAND ----------

consumer = consumer.alias("c").join(reading_temp.alias("b"), consumer.analytic_id == reading.Analytic_Id, "left_outer").select("c.analytic_id", "c.consumer_city", "c.consumer_postcode","c.consumer_country", "c.HasOptedOutOfEmail", "c.contact_created_date", "c.control_group", "c.gender", "c.registration_channel", "c.registration_date", "c.registration_channel_type", "c.marketing_program", "c.age_range", "c.registration_store_name", "c.registration_store_city", "c.registration_store_country", "c.membership_length", "c.store_buyer", "c.online_buyer", "c.multiple_channel_buyer", "c.last_purchase_date", "c.churn_status", "c.churn_date", "c.churn_date_final", "c.last_read", "c.num_days", "c.reading_activity", "b.num_days_30")
consumer = consumer.fillna(10000, subset=['num_days_30'])

# COMMAND ----------

# MAGIC %md **3.3.2. Email reading activity 60 days ago**

# COMMAND ----------

email2_temp = email2.filter(f.col('CreatedDate')<f.date_sub(f.current_date(),60))
email2_temp.createOrReplaceTempView("df_email2_temp")
reading_temp = spark.sql("SELECT Analytic_Id, MAX(et4ae5__DateOpened__c) AS last_read FROM df_email2_temp GROUP BY Analytic_Id ")
reading_temp = reading_temp.withColumn("num_days_60", f.datediff(f.date_sub(f.current_date(),60),f.col("last_read")))

# COMMAND ----------

consumer = consumer.alias("c").join(reading_temp.alias("b"), consumer.analytic_id == reading.Analytic_Id, "left_outer").select("c.analytic_id", "c.consumer_city", "c.consumer_postcode","c.consumer_country", "c.HasOptedOutOfEmail", "c.contact_created_date", "c.control_group", "c.gender", "c.registration_channel", "c.registration_date", "c.registration_channel_type", "c.marketing_program", "c.age_range", "c.registration_store_name", "c.registration_store_city", "c.registration_store_country", "c.membership_length", "c.store_buyer", "c.online_buyer", "c.multiple_channel_buyer", "c.last_purchase_date", "c.churn_status", "c.churn_date", "c.churn_date_final", "c.last_read", "c.num_days", "c.reading_activity", "c.num_days_30", "b.num_days_60")
consumer = consumer.fillna(10000, subset=['num_days_60'])

# COMMAND ----------

# MAGIC %md **3.3.3. Email reading activities 90 days ago**

# COMMAND ----------

email2_temp = email2.filter(f.col('CreatedDate')<f.date_sub(f.current_date(),90))
email2_temp.createOrReplaceTempView("df_email2_temp")
reading_temp = spark.sql("SELECT Analytic_Id, MAX(et4ae5__DateOpened__c) AS last_read FROM df_email2_temp GROUP BY Analytic_Id ")
reading_temp = reading_temp.withColumn("num_days_90", f.datediff(f.date_sub(f.current_date(),90),f.col("last_read")))

# COMMAND ----------

consumer = consumer.alias("c").join(reading_temp.alias("b"), consumer.analytic_id == reading.Analytic_Id, "left_outer").select("c.analytic_id", "c.consumer_city", "c.consumer_postcode","c.consumer_country", "c.HasOptedOutOfEmail", "c.contact_created_date", "c.control_group", "c.gender", "c.registration_channel", "c.registration_date", "c.registration_channel_type", "c.marketing_program", "c.age_range", "c.registration_store_name", "c.registration_store_city", "c.registration_store_country", "c.membership_length", "c.store_buyer", "c.online_buyer", "c.multiple_channel_buyer", "c.last_purchase_date", "c.churn_status", "c.churn_date", "c.churn_date_final", "c.last_read", "c.num_days", "c.reading_activity", "c.num_days_30", "c.num_days_60", "b.num_days_90")
consumer = consumer.fillna(10000, subset=['num_days_90'])

# COMMAND ----------

# MAGIC %md **3.3.4 Email reading activities 120 days ago**

# COMMAND ----------

email2_temp = email2.filter(f.col('CreatedDate')<f.date_sub(f.current_date(),120))
email2_temp.createOrReplaceTempView("df_email2_temp")
reading_temp = spark.sql("SELECT Analytic_Id, MAX(et4ae5__DateOpened__c) AS last_read FROM df_email2_temp GROUP BY Analytic_Id ")
reading_temp = reading_temp.withColumn("num_days_120", f.datediff(f.date_sub(f.current_date(),120),f.col("last_read")))

# COMMAND ----------

consumer = consumer.alias("c").join(reading_temp.alias("b"), consumer.analytic_id == reading.Analytic_Id, "left_outer").select("c.analytic_id", "c.consumer_city", "c.consumer_postcode","c.consumer_country", "c.HasOptedOutOfEmail", "c.contact_created_date", "c.control_group", "c.gender", "c.registration_channel", "c.registration_date", "c.registration_channel_type", "c.marketing_program", "c.age_range", "c.registration_store_name", "c.registration_store_city", "c.registration_store_country", "c.membership_length", "c.store_buyer", "c.online_buyer", "c.multiple_channel_buyer", "c.last_purchase_date", "c.churn_status", "c.churn_date", "c.churn_date_final", "c.last_read", "c.num_days", "c.reading_activity", "c.num_days_30", "c.num_days_60", "c.num_days_90", "b.num_days_120")
consumer = consumer.fillna(10000, subset=['num_days_120'])

# COMMAND ----------

# MAGIC %md **3.3.5. Email reading activities 150 days ago**

# COMMAND ----------

email2_temp = email2.filter(f.col('CreatedDate')<f.date_sub(f.current_date(),150))
email2_temp.createOrReplaceTempView("df_email2_temp")
reading_temp = spark.sql("SELECT Analytic_Id, MAX(et4ae5__DateOpened__c) AS last_read FROM df_email2_temp GROUP BY Analytic_Id ")
reading_temp = reading_temp.withColumn("num_days_150", f.datediff(f.date_sub(f.current_date(),150),f.col("last_read")))

# COMMAND ----------

consumer = consumer.alias("c").join(reading_temp.alias("b"), consumer.analytic_id == reading.Analytic_Id, "left_outer").select("c.analytic_id", "c.consumer_city", "c.consumer_postcode","c.consumer_country", "c.HasOptedOutOfEmail", "c.contact_created_date", "c.control_group", "c.gender", "c.registration_channel", "c.registration_date", "c.registration_channel_type", "c.marketing_program", "c.age_range", "c.registration_store_name", "c.registration_store_city", "c.registration_store_country", "c.membership_length", "c.store_buyer", "c.online_buyer", "c.multiple_channel_buyer", "c.last_purchase_date", "c.churn_status", "c.churn_date", "c.churn_date_final", "c.last_read", "c.num_days", "c.reading_activity", "c.num_days_30", "c.num_days_60", "c.num_days_90", "c.num_days_120", "b.num_days_150")
consumer = consumer.fillna(10000, subset=['num_days_150'])

# COMMAND ----------

# MAGIC %md **Get list of people who received emails**

# COMMAND ----------

email_receiver = spark.sql("SELECT DISTINCT analytic_id FROM df_email")
email_receiver.count()

# COMMAND ----------

email_receiver= email_receiver.withColumn("receive_email", lit(True))
consumer = consumer.alias("c").join(email_receiver.alias("b"), consumer.analytic_id == email_receiver.analytic_id, "left_outer").select("c.analytic_id", "c.consumer_city", "c.consumer_postcode","c.consumer_country", "c.HasOptedOutOfEmail", "c.contact_created_date", "c.control_group", "c.gender", "c.registration_channel", "c.registration_date", "c.registration_channel_type", "c.marketing_program", "c.age_range", "c.registration_store_name", "c.registration_store_city", "c.registration_store_country", "c.membership_length", "c.store_buyer", "c.online_buyer", "c.multiple_channel_buyer", "c.last_purchase_date", "c.churn_status", "c.churn_date", "c.churn_date_final", "c.last_read", "c.num_days", "c.reading_activity","c.num_days_30", "c.num_days_60", "c.num_days_90", "c.num_days_120", "c.num_days_150", "b.receive_email")
consumer = consumer.fillna(False, subset=['receive_email'])
consumer = consumer.dropDuplicates()
display(consumer)

# COMMAND ----------

# MAGIC %md **3.4. RMF(Recency, Monetary, Frequency)**

# COMMAND ----------

# MAGIC %md **3.4.1. Recency**

# COMMAND ----------

last_purchase = spark.sql("SELECT analytic_id, max(basket_created_date) AS last_purchase FROM df_basket GROUP BY Analytic_Id ")
last_purchase = last_purchase.withColumn("recency", f.datediff(f.current_date(),f.col("last_purchase")))
last_purchase = last_purchase.na.drop(subset = ["analytic_id"])

from sklearn.cluster import KMeans
import pandas as pd
pd_last_purchase = last_purchase.toPandas()
pd_last_purchase.dropna(inplace=True)

#build 4 clusters for recency and add it to dataframe
kmeans = KMeans(n_clusters=4)
kmeans.fit(pd_last_purchase[['recency']])
pd_last_purchase['recency_cluster'] = kmeans.predict(pd_last_purchase[['recency']])

#function for ordering cluster numbers
def order_cluster(cluster_field_name, target_field_name,df,ascending):
    new_cluster_field_name = 'new_' + cluster_field_name
    df_new = df.groupby(cluster_field_name)[target_field_name].mean().reset_index()
    df_new = df_new.sort_values(by=target_field_name,ascending=ascending).reset_index(drop=True)
    df_new['index'] = df_new.index
    df_final = pd.merge(df,df_new[[cluster_field_name,'index']], on=cluster_field_name)
    df_final = df_final.drop([cluster_field_name],axis=1)
    df_final = df_final.rename(columns={"index":cluster_field_name})
    return df_final

pd_last_purchase = order_cluster('recency_cluster', 'recency',pd_last_purchase,False)

# COMMAND ----------

# MAGIC %md **3.4.2. Frequency**

# COMMAND ----------

frequency = spark.sql("SELECT analytic_id, COUNT (basket_id) AS frequency FROM df_basket GROUP BY Analytic_Id ")
df_frequency = frequency.toPandas()
rfm = pd.merge(pd_last_purchase, df_frequency, on = 'analytic_id')

#k-means
kmeans = KMeans(n_clusters=4)
kmeans.fit(rfm[['frequency']])
rfm['frequency_cluster'] = kmeans.predict(rfm[['frequency']])

#order the frequency cluster
rfm = order_cluster('frequency_cluster', 'frequency',rfm ,True)

# COMMAND ----------

# MAGIC %md **3.4.3 Monetary**

# COMMAND ----------

revenue = spark.sql("SELECT analytic_id, SUM (purchase_sum_eur) AS revenue FROM df_basket GROUP BY analytic_id ")
revenue = revenue.na.drop(subset = ["analytic_id"])
df_revenue = revenue.toPandas()
rfm = pd.merge(rfm, df_revenue, on = 'analytic_id')

kmeans = KMeans(n_clusters = 4)
kmeans.fit(rfm[['revenue']])
rfm['revenue_cluster'] = kmeans.predict(rfm[['revenue']])

#order the cluster numbers
rfm = order_cluster('revenue_cluster', 'revenue', rfm, True)

# COMMAND ----------

rfm['overall_score'] = rfm['recency_cluster'] + rfm['frequency_cluster'] + rfm['revenue_cluster']
import numpy as np
rfm['segment'] = np.where(rfm['overall_score']>4,"High Value", 
                          np.where((rfm['overall_score'] > 2) & (rfm['overall_score'] < 5), "Mid Value", "Low Value")
                         )
df_rfm = spark.createDataFrame(rfm)

# COMMAND ----------

# MAGIC %md **3.5. RMF trend**

# COMMAND ----------

# MAGIC %md
# MAGIC **3.5.1 RMF cluster 30 days ago**

# COMMAND ----------

# MAGIC %md **Recency**

# COMMAND ----------

basket2_temp = df_basket2.filter(f.col("basket_created_date")<f.date_sub(f.current_date(),30))
basket2_temp.createOrReplaceTempView("df_basket2_temp")

last_purchase_30 = spark.sql("SELECT analytic_id, max(basket_created_date) AS last_purchase_30 FROM df_basket2_temp GROUP BY Analytic_Id ")
last_purchase_30 = last_purchase_30.withColumn("recency_30", f.datediff(f.date_sub(f.current_date(),30),f.col("last_purchase_30")))
last_purchase_30 = last_purchase_30.na.drop(subset = ["analytic_id"])
pd_last_purchase_30 = last_purchase_30.toPandas()

#build 4 clusters for recency and add it to dataframe
kmeans = KMeans(n_clusters=4)
kmeans.fit(pd_last_purchase_30[['recency_30']])
pd_last_purchase_30['recency_cluster_30'] = kmeans.predict(pd_last_purchase_30[['recency_30']])

pd_last_purchase_30 = order_cluster('recency_cluster_30', 'recency_30',pd_last_purchase_30,False)

# COMMAND ----------

# MAGIC %md **Frequency**

# COMMAND ----------

frequency_30 = spark.sql("SELECT analytic_id, COUNT (basket_id) AS frequency_30 FROM df_basket2_temp GROUP BY Analytic_Id ")
df_frequency_30 = frequency_30.toPandas()
rfm_30 = pd.merge(pd_last_purchase_30, df_frequency_30, on = 'analytic_id')

#k-means
kmeans = KMeans(n_clusters=4)
kmeans.fit(rfm_30[['frequency_30']])
rfm_30['frequency_cluster_30'] = kmeans.predict(rfm_30[['frequency_30']])

#order the frequency cluster
rfm_30 = order_cluster('frequency_cluster_30', 'frequency_30',rfm_30 ,True)

# COMMAND ----------

# MAGIC %md **Monetary**

# COMMAND ----------

revenue_30 = spark.sql("SELECT analytic_id, SUM (purchase_sum_eur) AS revenue_30 FROM df_basket2_temp GROUP BY analytic_id ")
revenue_30 = revenue_30.na.drop(subset = ["analytic_id"])
df_revenue_30 = revenue_30.toPandas()
rfm_30 = pd.merge(rfm_30, df_revenue_30, on = 'analytic_id')

kmeans = KMeans(n_clusters = 4)
kmeans.fit(rfm_30[['revenue_30']])
rfm_30['revenue_cluster_30'] = kmeans.predict(rfm_30[['revenue_30']])

#order the cluster numbers
rfm_30 = order_cluster('revenue_cluster_30', 'revenue_30', rfm_30, True)

# COMMAND ----------

rfm_30['overall_score_30'] = rfm_30['recency_cluster_30'] + rfm_30['frequency_cluster_30'] + rfm_30['revenue_cluster_30']
rfm_30['segment_30'] = np.where(rfm_30['overall_score_30']>4,"High Value", 
                          np.where((rfm_30['overall_score_30'] > 2) & (rfm_30['overall_score_30'] < 5), "Mid Value", "Low Value")
                         )
df_rfm_30 = spark.createDataFrame(rfm_30)

# COMMAND ----------

# MAGIC %md **3.5.2 RMF cluster 60 days ago**

# COMMAND ----------

# MAGIC %md **Recency**

# COMMAND ----------

basket2_temp = df_basket2.filter(f.col("basket_created_date")<f.date_sub(f.current_date(),60))
basket2_temp.createOrReplaceTempView("df_basket2_temp")

last_purchase_60 = spark.sql("SELECT analytic_id, max(basket_created_date) AS last_purchase_60 FROM df_basket2_temp GROUP BY Analytic_Id ")
last_purchase_60 = last_purchase_60.withColumn("recency_60", f.datediff(f.date_sub(f.current_date(),60),f.col("last_purchase_60")))
last_purchase_60 = last_purchase_60.na.drop(subset = ["analytic_id"])

pd_last_purchase_60 = last_purchase_60.toPandas()

#build 4 clusters for recency and add it to dataframe
kmeans = KMeans(n_clusters=4)
kmeans.fit(pd_last_purchase_60[['recency_60']])
pd_last_purchase_60['recency_cluster_60'] = kmeans.predict(pd_last_purchase_60[['recency_60']])

pd_last_purchase_60 = order_cluster('recency_cluster_60', 'recency_60',pd_last_purchase_60,False)

# COMMAND ----------

# MAGIC %md **Frequency**

# COMMAND ----------

frequency_60 = spark.sql("SELECT analytic_id, COUNT (basket_id) AS frequency_60 FROM df_basket2_temp GROUP BY Analytic_Id ")
df_frequency_60 = frequency_60.toPandas()
rfm_60 = pd.merge(pd_last_purchase_60, df_frequency_60, on = 'analytic_id')

#k-means
kmeans = KMeans(n_clusters=4)
kmeans.fit(rfm_60[['frequency_60']])
rfm_60['frequency_cluster_60'] = kmeans.predict(rfm_60[['frequency_60']])

#order the frequency cluster
rfm_60 = order_cluster('frequency_cluster_60', 'frequency_60',rfm_60 ,True)

# COMMAND ----------

# MAGIC %md **Monetary**

# COMMAND ----------

revenue_60 = spark.sql("SELECT analytic_id, SUM (purchase_sum_eur) AS revenue_60 FROM df_basket2_temp GROUP BY analytic_id ")
revenue_60 = revenue_60.na.drop(subset = ["analytic_id"])
df_revenue_60 = revenue_60.toPandas()
rfm_60 = pd.merge(rfm_60, df_revenue_60, on = 'analytic_id')

kmeans = KMeans(n_clusters = 4)
kmeans.fit(rfm_60[['revenue_60']])
rfm_60['revenue_cluster_60'] = kmeans.predict(rfm_60[['revenue_60']])

#order the cluster numbers
rfm_60 = order_cluster('revenue_cluster_60', 'revenue_60', rfm_60, True)

# COMMAND ----------

rfm_60['overall_score_60'] = rfm_60['recency_cluster_60'] + rfm_60['frequency_cluster_60'] + rfm_60['revenue_cluster_60']
rfm_60['segment_60'] = np.where(rfm_60['overall_score_60']>4,"High Value", 
                          np.where((rfm_60['overall_score_60'] > 2) & (rfm_60['overall_score_60'] < 5), "Mid Value", "Low Value")
                         )
df_rfm_60 = spark.createDataFrame(rfm_60)

# COMMAND ----------

# MAGIC %md **3.5.3. RMF cluster 90 days ago**

# COMMAND ----------

# MAGIC %md **Recency**

# COMMAND ----------

basket2_temp = df_basket2.filter(f.col("basket_created_date")<f.date_sub(f.current_date(),90))
basket2_temp.createOrReplaceTempView("df_basket2_temp")

last_purchase_90 = spark.sql("SELECT analytic_id, max(basket_created_date) AS last_purchase_90 FROM df_basket2_temp GROUP BY Analytic_Id ")
last_purchase_90 = last_purchase_90.withColumn("recency_90", f.datediff(f.date_sub(f.current_date(),90),f.col("last_purchase_90")))
last_purchase_90 = last_purchase_90.na.drop(subset = ["analytic_id"])

pd_last_purchase_90 = last_purchase_90.toPandas()

#build 4 clusters for recency and add it to dataframe
kmeans = KMeans(n_clusters=4)
kmeans.fit(pd_last_purchase_90[['recency_90']])
pd_last_purchase_90['recency_cluster_90'] = kmeans.predict(pd_last_purchase_90[['recency_90']])

pd_last_purchase_90 = order_cluster('recency_cluster_90', 'recency_90',pd_last_purchase_90,False)

# COMMAND ----------

# MAGIC %md **Frequency**

# COMMAND ----------

frequency_90 = spark.sql("SELECT analytic_id, COUNT(basket_id) AS frequency_90 FROM df_basket2_temp GROUP BY Analytic_Id")
df_frequency_90 = frequency_90.toPandas()
rfm_90 = pd.merge(pd_last_purchase_90, df_frequency_90, on = 'analytic_id')
#k-means
kmeans = KMeans(n_clusters=4)
kmeans.fit(rfm_90[['frequency_90']])
rfm_90['frequency_cluster_90'] = kmeans.predict(rfm_90[['frequency_90']])

#order the frequency cluster
rfm_90 = order_cluster('frequency_cluster_90', 'frequency_90', rfm_90, True)

# COMMAND ----------

# MAGIC %md **Monetary**

# COMMAND ----------

revenue_90 = spark.sql("SELECT analytic_id, SUM(purchase_sum_eur) AS revenue_90 FROM df_basket2_temp GROUP BY analytic_id")
revenue_90 = revenue_90.na.drop(subset=["analytic_id"])
df_revenue_90 = revenue_90.toPandas()
rfm_90 = pd.merge(rfm_90, df_revenue_90, on = 'analytic_id')
kmeans = KMeans(n_clusters = 4)
kmeans.fit(rfm_90[['revenue_90']])
rfm_90['revenue_cluster_90'] = kmeans.predict(rfm_90[['revenue_90']])

#order the cluster numbers
rfm_90 = order_cluster('revenue_cluster_90', 'revenue_90', rfm_90, True)

# COMMAND ----------

rfm_90['overall_score_90'] = rfm_90['recency_cluster_90'] + rfm_90['frequency_cluster_90'] + rfm_90['revenue_cluster_90']
rfm_90['segment_90'] = np.where(rfm_90['overall_score_90']>4, "High Value",
                               np.where((rfm_90['overall_score_90']>2) & (rfm_90['overall_score_90']<5), "Mid Value", "Low Value")
                               )
df_rfm_90 = spark.createDataFrame(rfm_90)

# COMMAND ----------

# MAGIC %md **3.5.4. RFM cluster 120 days ago**

# COMMAND ----------

# MAGIC %md **Recency**

# COMMAND ----------

basket2_temp = df_basket2.filter(f.col("basket_created_date")<f.date_sub(f.current_date(),120))
basket2_temp.createOrReplaceTempView("df_basket2_temp")

last_purchase_120 = spark.sql("SELECT analytic_id, MAX(basket_created_date) AS last_purchase_120 FROM df_basket2_temp GROUP BY Analytic_Id")
last_purchase_120 = last_purchase_120.withColumn("recency_120", f.datediff(f.date_sub(f.current_date(),120), f.col("last_purchase_120")))
last_purchase_120 = last_purchase_120.na.drop(subset = ['analytic_id'])

pd_last_purchase_120 = last_purchase_120.toPandas()

#build 4 clusters for recency and add it to dataframe
kmeans = KMeans(n_clusters=4)
kmeans.fit(pd_last_purchase_120[['recency_120']])
pd_last_purchase_120['recency_cluster_120'] = kmeans.predict(pd_last_purchase_120[['recency_120']])

pd_last_purchase_120 = order_cluster('recency_cluster_120', 'recency_120', pd_last_purchase_120, False)

# COMMAND ----------

# MAGIC %md **Frequency**

# COMMAND ----------

frequency_120 = spark.sql("SELECT analytic_id, COUNT(basket_id) AS frequency_120 FROM df_basket2_temp GROUP BY analytic_id")
df_frequency_120 = frequency_120.toPandas()
rfm_120 = pd.merge(pd_last_purchase_120, df_frequency_120, on = 'analytic_id')
#k-means
kmeans = KMeans(n_clusters = 4)
kmeans.fit(rfm_120[['frequency_120']])
rfm_120['frequency_cluster_120'] = kmeans.predict(rfm_120[['frequency_120']])

#order the frequency cluster
rfm_120 = order_cluster('frequency_cluster_120', 'frequency_120', rfm_120, True)

# COMMAND ----------

# MAGIC %md **Monetary**

# COMMAND ----------

revenue_120 = spark.sql("SELECT analytic_id, SUM(purchase_sum_eur) AS revenue_120 FROM df_basket2_temp GROUP BY analytic_id")
revenue_120 = revenue_120.na.drop(subset=['analytic_id'])
df_revenue_120 = revenue_120.toPandas()
rfm_120 = pd.merge(rfm_120, df_revenue_120, on = 'analytic_id')
kmeans = KMeans(n_clusters = 4)
kmeans.fit(rfm_120[['revenue_120']])
rfm_120['revenue_cluster_120'] = kmeans.predict(rfm_120[['revenue_120']])

#order the cluster numbers
rfm_120 = order_cluster('revenue_cluster_120', 'revenue_120', rfm_120, True)

# COMMAND ----------

rfm_120['overall_score_120'] = rfm_120['recency_cluster_120'] + rfm_120['frequency_cluster_120'] + rfm_120['revenue_cluster_120']
rfm_120['segment_120'] = np.where(rfm_120['overall_score_120']>4, "High Value",
                                 np.where(
                                   (rfm_120['overall_score_120'] >2) & (rfm_120['overall_score_120']<5), "Mid Value", "Low Value")
                                 )
df_rfm_120 = spark.createDataFrame(rfm_120)

# COMMAND ----------

# MAGIC %md **3.5.5. RMF cluster 150 days ago**

# COMMAND ----------

# MAGIC %md **Recency**

# COMMAND ----------

basket2_temp = df_basket2.filter(f.col("basket_created_date")<f.date_sub(f.current_date(),150))
basket2_temp.createOrReplaceTempView("df_basket2_temp")

last_purchase_150 = spark.sql("SELECT analytic_id, MAX(basket_created_date) AS last_purchase_150 FROM df_basket2_temp GROUP BY analytic_id")
last_purchase_150 = last_purchase_150.withColumn("recency_150", f.datediff(f.date_sub(f.current_date(),150), f.col("last_purchase_150")))
last_purchase_150 = last_purchase_150.na.drop(subset=['analytic_id'])
pd_last_purchase_150 = last_purchase_150.toPandas()
#build 4 clusters for recency and add it to dataframe
kmeans = KMeans(n_clusters=4)
kmeans.fit(pd_last_purchase_150[['recency_150']])
pd_last_purchase_150['recency_cluster_150'] = kmeans.predict(pd_last_purchase_150[['recency_150']])

pd_last_purchase_150 = order_cluster('recency_cluster_150', 'recency_150', pd_last_purchase_150, False)

# COMMAND ----------

# MAGIC %md **Frequency**

# COMMAND ----------

frequency_150 = spark.sql("SELECT analytic_id, COUNT(basket_id) AS frequency_150 FROM df_basket2_temp GROUP BY analytic_id")
df_frequency_150 = frequency_150.toPandas()
rfm_150 = pd.merge(pd_last_purchase_150, df_frequency_150, on = 'analytic_id')
#k-means
kmeans = KMeans(n_clusters=4)
kmeans.fit(rfm_150[['frequency_150']])
rfm_150['frequency_cluster_150'] = kmeans.predict(rfm_150[['frequency_150']])

#order the frequency cluster
rfm_150 = order_cluster('frequency_cluster_150', 'frequency_150', rfm_150, True)

# COMMAND ----------

# MAGIC %md **Monetary**

# COMMAND ----------

revenue_150 = spark.sql("SELECT analytic_id, SUM(purchase_sum_eur) AS revenue_150 FROM df_basket2_temp GROUP BY analytic_id")
revenue_150 = revenue_150.na.drop(subset=["analytic_id"])
df_revenue_150 = revenue_150.toPandas()
rfm_150 = pd.merge(rfm_150, df_revenue_150, on = 'analytic_id')
kmeans = KMeans(n_clusters=4)
kmeans.fit(rfm_150[['revenue_150']])
rfm_150['revenue_cluster_150'] = kmeans.predict(rfm_150[['revenue_150']])

#order the cluster numbers
rfm_150 = order_cluster('revenue_cluster_150', 'revenue_150', rfm_150, True)

# COMMAND ----------

rfm_150['overall_score_150'] = rfm_150['recency_cluster_150'] + rfm_150['frequency_cluster_150'] + rfm_150['revenue_cluster_150']
rfm_150['segment_150'] = np.where(rfm_150['overall_score_150']>4, "High Value",
                                 np.where((rfm_150['overall_score_150']>2) & (rfm_150['overall_score_150']<5), "Mid Value", "Low Value")
                                 )
df_rfm_150 = spark.createDataFrame(rfm_150)

# COMMAND ----------

df_rfm_joined = df_rfm.alias("a").join(df_rfm_30.alias("b"), df_rfm.analytic_id==df_rfm_30.analytic_id, "left_outer")\
                .select("a.analytic_id", "a.recency", "a.recency_cluster", "a.frequency", "a.frequency_cluster", "a.revenue", "a.revenue_cluster",
                      "a.overall_score", "a.segment", "b.recency_30", "b.recency_cluster_30", "b.frequency_30", "b.frequency_cluster_30",
                      "b.revenue_30", "b.revenue_cluster_30", "b.overall_score_30", "b.segment_30")
df_rfm_joined1 = df_rfm_joined.alias("a").join(df_rfm_60.alias("b"), df_rfm_joined.analytic_id==df_rfm_60.analytic_id, "left_outer")\
                .select("a.analytic_id", "a.recency", "a.recency_cluster", "a.frequency", "a.frequency_cluster", "a.revenue", "a.revenue_cluster",
                      "a.overall_score", "a.segment", "a.recency_30", "a.recency_cluster_30", "a.frequency_30", "a.frequency_cluster_30",
                      "a.revenue_30", "a.revenue_cluster_30", "a.overall_score_30", "a.segment_30",
                       "b.recency_60", "b.recency_cluster_60", "b.frequency_60", "b.frequency_cluster_60",
                      "b.revenue_60", "b.revenue_cluster_60", "b.overall_score_60", "b.segment_60")
df_rfm_joined2 = df_rfm_joined1.alias("a").join(df_rfm_90.alias("b"), df_rfm_joined1.analytic_id==df_rfm_90.analytic_id, "left_outer")\
                .select("a.analytic_id", "a.recency", "a.recency_cluster", "a.frequency", "a.frequency_cluster", "a.revenue", "a.revenue_cluster",
                      "a.overall_score", "a.segment", "a.recency_30", "a.recency_cluster_30", "a.frequency_30", "a.frequency_cluster_30",
                      "a.revenue_30", "a.revenue_cluster_30", "a.overall_score_30", "a.segment_30",
                       "a.recency_60", "a.recency_cluster_60", "a.frequency_60", "a.frequency_cluster_60",
                      "a.revenue_60", "a.revenue_cluster_60", "a.overall_score_60", "a.segment_60",
                       "b.recency_90", "b.recency_cluster_90", "b.frequency_90", "b.frequency_cluster_90",
                      "b.revenue_90", "b.revenue_cluster_90", "b.overall_score_90", "b.segment_90")
df_rfm_joined3 = df_rfm_joined2.alias("a").join(df_rfm_120.alias("b"), df_rfm_joined2.analytic_id==df_rfm_120.analytic_id, "left_outer")\
                .select("a.analytic_id", "a.recency", "a.recency_cluster", "a.frequency", "a.frequency_cluster", "a.revenue", "a.revenue_cluster",
                      "a.overall_score", "a.segment", "a.recency_30", "a.recency_cluster_30", "a.frequency_30", "a.frequency_cluster_30",
                      "a.revenue_30", "a.revenue_cluster_30", "a.overall_score_30", "a.segment_30",
                       "a.recency_60", "a.recency_cluster_60", "a.frequency_60", "a.frequency_cluster_60",
                      "a.revenue_60", "a.revenue_cluster_60", "a.overall_score_60", "a.segment_60",
                       "a.recency_90", "a.recency_cluster_90", "a.frequency_90", "a.frequency_cluster_90",
                      "a.revenue_90", "a.revenue_cluster_90", "a.overall_score_90", "a.segment_90",
                       "b.recency_120", "b.recency_cluster_120", "b.frequency_120", "b.frequency_cluster_120",
                      "b.revenue_120", "b.revenue_cluster_120", "b.overall_score_120", "b.segment_120")
df_rfm_joined4 = df_rfm_joined3.alias("a").join(df_rfm_150.alias("b"), df_rfm_joined3.analytic_id==df_rfm_150.analytic_id, "left_outer")\
                .select("a.analytic_id", "a.recency", "a.recency_cluster", "a.frequency", "a.frequency_cluster", "a.revenue", "a.revenue_cluster",
                      "a.overall_score", "a.segment", "a.recency_30", "a.recency_cluster_30", "a.frequency_30", "a.frequency_cluster_30",
                      "a.revenue_30", "a.revenue_cluster_30", "a.overall_score_30", "a.segment_30",
                       "a.recency_60", "a.recency_cluster_60", "a.frequency_60", "a.frequency_cluster_60",
                      "a.revenue_60", "a.revenue_cluster_60", "a.overall_score_60", "a.segment_60",
                       "a.recency_90", "a.recency_cluster_90", "a.frequency_90", "a.frequency_cluster_90",
                      "a.revenue_90", "a.revenue_cluster_90", "a.overall_score_90", "a.segment_90",
                       "a.recency_120", "a.recency_cluster_120", "a.frequency_120", "a.frequency_cluster_120",
                      "a.revenue_120", "a.revenue_cluster_120", "a.overall_score_120", "a.segment_120",
                       "b.recency_150", "b.recency_cluster_150", "b.frequency_150", "b.frequency_cluster_150",
                      "b.revenue_150", "b.revenue_cluster_150", "b.overall_score_150", "b.segment_150")
display(df_rfm_joined4)

# COMMAND ----------

# MAGIC %md **4.Store view**

# COMMAND ----------

df_store = spark.sql("SELECT bp.basket_product_id,bp.basket_id,bp.product_metadata,bp.value_eur,bp.quantity,p.Name AS product_name,p.Brand__c AS brand,p.Business_Category__c AS business_category,b.basket_created_date,b.channel_name,b.channel,b.voucher_amount_used,b.channel_type,b.analytic_id,ch.City__c AS store_city,ch.Country__c AS store_country,ch.Postal_Code__c AS store_postal_code,ch.Type__c AS store_type FROM df_basket_product AS bp JOIN df_product_metadata AS p ON bp.product_metadata = p.Id JOIN df_basket AS b ON b.basket_id = bp.basket_id JOIN df_channel AS ch ON b.channel = ch.Id")
df_store = df_store.withColumn("basket_created_date", to_timestamp(df_store.basket_created_date, 'yyyy-MM-dd HH:mm:ss').alias('dt'))
display(df_store)

# COMMAND ----------

# MAGIC %md **Write data to data lake gold layer**

# COMMAND ----------

# MAGIC %run ../common

# COMMAND ----------

write_to_gold(df=consumer, tablename="MyIittala_contact", args={})

# COMMAND ----------

write_to_gold(df = df_rfm_joined4, tablename = "Consumer360_RFM", args={})

# COMMAND ----------

write_to_gold(df = df_basket2, tablename = "Consumer360_basket", args={})

# COMMAND ----------

write_to_gold(df = df_store, tablename = "Consumer360_store", args={})

# COMMAND ----------

