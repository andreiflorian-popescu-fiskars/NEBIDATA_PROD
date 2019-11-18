# Getting current git branch name, see https://stackoverflow.com/questions/6245570
$BRANCH=$(git symbolic-ref --short HEAD)

Write-Output " * Push-to-Databricks: On local git branch $BRANCH"

Write-Output " * Clearing databricks path /Shared/branches/$BRANCH/ ..."
& databricks workspace rm --recursive /Shared/branches/$BRANCH/

Write-Output " * Copy local notebooks to /Shared/branches/$BRANCH/ ..."
& databricks workspace import_dir notebooks/ /Shared/branches/$BRANCH/ 

Write-Output " * Done"