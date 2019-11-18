# Pushing notebooks to/from databricks

### Pull notebooks from Databricks to local git repo
```
./pull_from_dbx.sh
```

### Push notebooks from local git repo to Databricks 
```
./pull_from_dbx.sh
```

These are bash scripts and have only been tested under OS X.

In databricks, the `notebooks`-directory is replicated under `/Shared/branches/<branch name>/`.

With this sectup:
 - in the production environment: notebooks should run from  `/Shared/branches/master/`.
 - in the test environment: development and test runs should use notebooks under `/Shared/branches/<name of feature branch>/`.
