# Getting current git branch name, see https://stackoverflow.com/questions/6245570
$BRANCH=$(git symbolic-ref --short HEAD)
Write-Output " * Pull-from-Databricks: On local git branch $BRANCH"

Write-Output "Recursively deleting notebooks directory on local machine ..."
rm -rf ./notebooks

Write-Output "Copying notebooks in /Shared/branches/$BRANCH/ to local computer ..."
& databricks workspace export_dir /Shared/branches/$BRANCH/ ./notebooks/

Write-Output "Done"