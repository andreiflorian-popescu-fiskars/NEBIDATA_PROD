# Databricks notebook source
import numpy as np
import pandas as pd

# COMMAND ----------

# Extra

# COMMAND ----------

from bokeh.layouts import column, row, WidgetBox
from bokeh.models import Panel
from bokeh.models.widgets import Tabs

# COMMAND ----------

from bokeh.io import output_file, show
from bokeh.layouts import gridplot
from bokeh.plotting import figure
from bokeh.layouts import layout
from bokeh.models.widgets import CheckboxGroup

from bokeh.io import output_file, show
from bokeh.models import Slider

# COMMAND ----------

from bokeh.plotting import figure
from bokeh.embed import components, file_html
from bokeh.resources import CDN


# COMMAND ----------

# MAGIC %md
# MAGIC ## Load data (restricted to FI, Iittala)

# COMMAND ----------

from pyspark.storagelevel import StorageLevel
import pyspark.sql.functions as f

import itertools, collections, datetime
import numpy as np

# COMMAND ----------

df = (spark
  .sql("select * from matias_joined_sales_data3")
  .filter("BasketTimestamp IS NOT NULL")
  .filter("ChannelCountry == 'FI' AND Brand == 'Iittala' AND CurrencyIsoCode=='EUR'")
  .persist(StorageLevel.MEMORY_AND_DISK).persist(StorageLevel.MEMORY_AND_DISK)
)
df.count()

# COMMAND ----------

def print_null_statistics(df):
  nr_rows = df.count()
  for col_name in df.columns:
      null_ratio = df.filter(f.col(col_name).isNull()).count() / nr_rows
      print(f"{col_name} ".ljust(40) + f"(null ratio {null_ratio})")
    
print_null_statistics(df)

# COMMAND ----------

from bokeh.plotting import figure
from bokeh.embed import components, file_html
from bokeh.resources import CDN
from bokeh.models import DatetimeTickFormatter

# COMMAND ----------

df_plot = (df.select("Value", "BasketTimestamp")).toPandas()
df_plot.index = df_plot['BasketTimestamp']
resampled = df_plot["Value"].resample("W").sum().reset_index()

p = figure(plot_width=1000, plot_height=300,
           title="", y_axis_label='Weekly sales (EUR)', x_axis_label='', 
           x_axis_type='datetime')

p.line(resampled["BasketTimestamp"], resampled["Value"], legend_label="FI, Iittala: Salesforce", line_width=2)

html = file_html(p, CDN, "my plot1")
displayHTML(html)

# COMMAND ----------

# MAGIC %md 
# MAGIC # Prophet model development and cross-validation metrics

# COMMAND ----------

# Note: since we use *week* as units, the last day included is last day of last week in 2018 

df_train = (df.filter(f.col("BasketTimestamp") <= f.lit("2018-12-30"))
         #.filter("ChannelName == 'Iittala webstore'")
        ).toPandas()
df_train.index = df_train["BasketTimestamp"]
df_train = df_train["Value"].resample("W").sum().reset_index()
df_train.columns = ["ds", "y"]

print("Train data span", min(df_train["ds"]), max(df_train["ds"]))
print(sum(df_train["y"]> 0)/len(df_train))

# COMMAND ----------

# Compute total sales in 2019
import pyspark.sql.functions as F     
from fbprophet import Prophet
import logging, datetime
logger = spark._jvm.org.apache.log4j
logging.getLogger("py4j").setLevel(logging.ERROR)

# COMMAND ----------

# https://forums.databricks.com/questions/17799/-infopy4jjava-gatewayreceived-command-c-on-object.html
# TODO: Use Box-Cox transform to transform data
# https://mode.com/example-gallery/forecasting_prophet_python_cookbook/
# Prophet w. non-daily data: https://facebook.github.io/prophet/docs/non-daily_data.html
#
# Modelling (likes on instragram)
# https://towardsdatascience.com/forecasting-in-python-with-facebook-prophet-29810eb57e66
def get_model():
  return Prophet(
      interval_width=0.8,
      mcmc_samples=0,
      growth='linear', # check this
      daily_seasonality=False,
      weekly_seasonality=False,
      yearly_seasonality=True,
      seasonality_mode='multiplicative'
  )

p_model = get_model()

# Disabling holidays removed huge spikes in cross-validation plot and seemed to make
# prediction more robust.
#p_model.add_country_holidays(country_name='FI')

p_model.fit(df_train)

# COMMAND ----------

from fbprophet.diagnostics import cross_validation
df_cv = cross_validation(p_model, initial='800 days', period='10 days', horizon = '365 days')

res = []

for idx, df_g in df_cv.groupby('cutoff'):
    residual = df_g['y'] - df_g['yhat']
    assert len(df_g) == 52 or len(df_g) == 53
    predicted_sales = np.sum(df_g['yhat'])
    real_sales = np.sum(df_g['y'])
    res += [{
        "cutoff_date":idx, 
        "mean_res": np.mean(residual),
        "pred_sales": predicted_sales, 
        "real_sales": real_sales, 
        "rel_error_percent": 100*(predicted_sales - real_sales)/real_sales
    }]

# COMMAND ----------

cv_summary_df = pd.DataFrame(res)
cv_summary_df.describe()["rel_error_percent"].reset_index().transpose()

# COMMAND ----------

p = figure(plot_width=600, 
           plot_height=300, 
           title="", 
           x_axis_label='train-validation cut-off date', 
           y_axis_label='rel_error_percent', 
           x_axis_type='datetime')
p.line(cv_summary_df["cutoff_date"], 
       cv_summary_df["rel_error_percent"], 
       line_width=2)

displayHTML(file_html(p, CDN, "my plot1"))

# COMMAND ----------

# https://github.com/facebook/prophet/blob/8c48f5b0429d127f6243110ff13f61a322cbf227/python/fbprophet/forecaster.py#L1491
future_pd = p_model.make_future_dataframe(
    periods=52,
    freq='W',
    include_history=True
)

forecast_pd = p_model.predict(future_pd)
print("Future window: ", min(future_pd["ds"]), "...", max(future_pd["ds"]))
print("Forecast window: ", min(forecast_pd["ds"]), "...", max(forecast_pd["ds"]))

# COMMAND ----------

display(p_model.plot_components(forecast_pd))

# COMMAND ----------

# MAGIC %md
# MAGIC # Prediction for 2019

# COMMAND ----------

# TODO

# COMMAND ----------

# MAGIC %md
# MAGIC # Prediction for 2020

# COMMAND ----------

df_train = (df.filter(f.col("BasketTimestamp") <= f.lit("2018-12-30"))).toPandas()
df_train.index = df_train["BasketTimestamp"]
df_train = df_train["Value"].resample("W").sum().reset_index()
df_train.columns = ["ds", "y"]

print("Train data span", min(df_train["ds"]), max(df_train["ds"]))
print(sum(df_train["y"] > 0)/len(df_train))

# COMMAND ----------

# Use same model as developed above
p_model = get_model()

p_model.fit(df_train)

# COMMAND ----------

# MAGIC %md
# MAGIC # Sales by channel

# COMMAND ----------

df_plot = (df_fiit
     .filter(f.col("BasketTimestamp") < f.lit("2019-12-31"))
     .filter("ChannelName == 'Iittala webstore'")
    ).toPandas()
df_plot.index = df_plot["BasketTimestamp"]

#df_plot = pd.DataFrame(df_plot)

fig, axs = plt.subplots(nrows=5, ncols=1, sharex=True, figsize=(12, 8))

for ax, scale in zip(axs, list(reversed(["D", "W", "M", "Q", "Y"]))):
  for year in [2014,2015,2016,2017,2018,2019,2020]:
      ax.axvline(x=datetime.datetime(year, 1, 1), ymin=0, ymax=1, alpha=0.6, color="gray", dashes=[2, 4])
      
  df_plot_ax = df_plot["Value"].resample(scale).sum().reset_index()
  df_plot_ax.columns = ["ds", "y"]
  ax.set_ylabel("EUR/" + scale)
  ax.plot(df_plot_ax["ds"], df_plot_ax["y"], 'o-', label="Total predicted sales (EUR)")

#axs[-1].set_xlabel("Days in prediction window")
display(fig)

# COMMAND ----------

from scipy.stats import boxcox
from scipy.special import inv_boxcox

# COMMAND ----------

# Compute total sales in 2019
import pyspark.sql.functions as F     
from fbprophet import Prophet
import numpy as np
import pandas as pd
import logging, datetime
logger = spark._jvm.org.apache.log4j
logging.getLogger("py4j").setLevel(logging.ERROR)

# COMMAND ----------

#####

def window_day(day_nr):
    return (datetime.datetime(2018, 7, 1)  + datetime.timedelta(days=day_nr)).strftime("%Y-%m-%d")
  
#assert window_day(day_nr=0) == "2019-01-01"
#assert window_day(day_nr=1) == "2019-01-02"

start_day = window_day(day_nr=0)

####
df_train = (df_fiit
     .filter(f.col("BasketTimestamp") < f.lit(start_day))
     .filter("ChannelName == 'Iittala webstore'")
    ).toPandas()
df_train.index = df_train["BasketTimestamp"]
df_train = df_train["Value"].resample("D").sum().reset_index()
df_train.columns = ["ds", "y"]

######
#df_train['y'], lam = boxcox(df_train['y'])
######

#df_train = df_train[df_train["y"] > 0]

print("Train data span", min(df_train["ds"]), max(df_train["ds"]))

p_model = Prophet(#mcmc_samples=300,
    interval_width=0.80,
    #growth='linear',
    daily_seasonality=True,
    weekly_seasonality=True,
    yearly_seasonality=True,
    seasonality_mode='multiplicative'
)

p_model.add_country_holidays(country_name='FI')

p_model.fit(df_train)

def percent_error(prediction_window):
    end_day = window_day(day_nr=prediction_window)

    print("Start", start_day, "End", end_day, "prediction_window", prediction_window)
    
    actual_sales = (df_fiit
        .filter("ChannelName == 'Iittala webstore'")
        .filter(f.col("BasketTimestamp") >= f.lit(start_day))
        .filter(f.col("BasketTimestamp") <= f.lit(end_day))
        .agg(f.sum("Value"))).collect()[0][0]

    future_pd = p_model.make_future_dataframe(
        periods=prediction_window,
        freq='D',
        include_history=False
    )

    forecast_pd = p_model.predict(future_pd)
    assert len(forecast_pd["ds"]) == len(set(forecast_pd["ds"]))
    #forecast_pd[['yhat', 'yhat_upper','yhat_lower']] = forecast_pd[['yhat','yhat_upper','yhat_lower']].apply(lambda x: inv_boxcox(x, lam))

    print("Forecast window: ", min(forecast_pd["ds"]), "...", max(forecast_pd["ds"]))
    
        # https://github.com/facebook/prophet/blob/8c48f5b0429d127f6243110ff13f61a322cbf227/python/fbprophet/forecaster.py#L1491
    future_pd = p_model.make_future_dataframe(
        periods=prediction_window,
        freq='D',
        include_history=False
    )

    forecast_pd = p_model.predict(future_pd)
    assert len(forecast_pd["ds"]) == len(set(forecast_pd["ds"]))
    assert len(forecast_pd) == prediction_window
    print("Forecast window: ", min(forecast_pd["ds"]), "...", max(forecast_pd["ds"]))
    
    predicted_sales = sum(forecast_pd["yhat"])
    print("predicted sales", predicted_sales, "actual sales", actual_sales)
    rel_error = (actual_sales - predicted_sales)/actual_sales
    return {"pred_window": prediction_window, "rel_error": rel_error, "pred_sales": predicted_sales, "actual_sales": actual_sales}

bench_data = [percent_error(prediction_window=int(days)) for days in np.linspace(2, 365, 10)]

# COMMAND ----------

df_plot = pd.DataFrame(bench_data[2:])

fig, [ax1, ax2] = plt.subplots(nrows=2, ncols=1, sharex=True, figsize=(12, 4))

ax1.plot(df_plot["pred_window"], df_plot["pred_sales"], 'o-', label="Total predicted sales (EUR)")
ax1.plot(df_plot["pred_window"], df_plot["actual_sales"], 'o-', label="Total actual sales (EUR)")
ax1.legend(loc='upper center', bbox_to_anchor=(0.5, 1.15), ncol=3, fancybox=False, shadow=False)
    
ax2.plot(df_plot["pred_window"], df_plot["rel_error"], 'o-', label="Relative error")
ax2.legend(loc='upper center', bbox_to_anchor=(0.5, 1.15), ncol=3, fancybox=False, shadow=False)
ax2.set_xlabel("Days in prediction window")
display(fig)

# COMMAND ----------

# MAGIC %md
# MAGIC # One-off analysis

# COMMAND ----------

df_train = (df_fiit
         .filter(f.col("BasketTimestamp") < f.lit("2019-01-01"))
         #.filter("ChannelName == 'Iittala webstore'")
        ).toPandas()
df_train.index = df_train["BasketTimestamp"]
df_train = df_train["Value"].resample("W").sum().reset_index()
df_train.columns = ["ds", "y"]

print("Train data span", min(df_train["ds"]), max(df_train["ds"]))

# COMMAND ----------

sum(df_train["y"]> 0)/len(df_train)

# COMMAND ----------

# https://forums.databricks.com/questions/17799/-infopy4jjava-gatewayreceived-command-c-on-object.html
# TODO: Use Box-Cox transform to transform data
# https://mode.com/example-gallery/forecasting_prophet_python_cookbook/
# Prophet w. non-daily data: https://facebook.github.io/prophet/docs/non-daily_data.html
#
# Modelling (likes on instragram)
# https://towardsdatascience.com/forecasting-in-python-with-facebook-prophet-29810eb57e66
p_model = Prophet(
    interval_width=0.8,
    mcmc_samples=0,
    #growth='linear',
    daily_seasonality="auto",
    weekly_seasonality="auto",
    yearly_seasonality="auto",
    seasonality_mode='multiplicative'
) #.add_seasonality(name="monthly", )

#p_model.add_country_holidays(country_name='FI')
p_model.fit(df_train)

# COMMAND ----------

# https://github.com/facebook/prophet/blob/8c48f5b0429d127f6243110ff13f61a322cbf227/python/fbprophet/forecaster.py#L1491
future_pd = p_model.make_future_dataframe(
    periods=52//2,
    freq='W',
    include_history=True
)

forecast_pd = p_model.predict(future_pd)
print("Forecast window: ", min(forecast_pd["ds"]), "...", max(forecast_pd["ds"]))

# COMMAND ----------

display(p_model.plot(forecast_pd, xlabel='date', ylabel='sales'))

# COMMAND ----------

fig, ax = plt.subplots(nrows=1, ncols=1, sharex=True, figsize=(12, 5))

ax.plot(forecast_pd["ds"], forecast_pd["yhat"], 'o-', label="x")
ax.legend(loc='upper center', bbox_to_anchor=(0.5, 1.15), ncol=3, fancybox=False, shadow=False)
display(fig)

# COMMAND ----------

display(p_model.plot(forecast_pd, xlabel='date', ylabel='sales'))

# COMMAND ----------


