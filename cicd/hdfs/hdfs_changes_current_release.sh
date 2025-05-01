echo "Running script hdfs_changes_current_release.sh"

hdfs dfs -mkdir -p {cluster_address}/boe-data/{hdfs_env}/data/raw/ccpsst/logs
hdfs dfs -mkdir -p {cluster_address}/boe-data/{hdfs_env}/data/raw/ccpsst/manifest
hdfs dfs -mkdir -p {cluster_address}/boe-data/{hdfs_env}/data/raw/ccpsst/submissions
hdfs dfs -mkdir -p {cluster_address}/boe-data/{hdfs_env}/data/raw/ccpsst/xml

hdfs dfs -mkdir -p {cluster_address}/boe-data/{hdfs_env}/data/raw/ccpsst/xml/ICEU
hdfs dfs -mkdir -p {cluster_address}/boe-data/{hdfs_env}/data/raw/ccpsst/xml/ICEU/CCPSTC
hdfs dfs -mkdir -p {cluster_address}/boe-data/{hdfs_env}/data/raw/ccpsst/xml/ICEU/CCPSTL
hdfs dfs -mkdir -p {cluster_address}/boe-data/{hdfs_env}/data/raw/ccpsst/xml/LCHL
hdfs dfs -mkdir -p {cluster_address}/boe-data/{hdfs_env}/data/raw/ccpsst/xml/LCHL/CCPSTC
hdfs dfs -mkdir -p {cluster_address}/boe-data/{hdfs_env}/data/raw/ccpsst/xml/LCHL/CCPSTL
hdfs dfs -mkdir -p {cluster_address}/boe-data/{hdfs_env}/data/raw/ccpsst/xml/LMEC
hdfs dfs -mkdir -p {cluster_address}/boe-data/{hdfs_env}/data/raw/ccpsst/xml/LMEC/CCPSTC
hdfs dfs -mkdir -p {cluster_address}/boe-data/{hdfs_env}/data/raw/ccpsst/xml/LMEC/CCPSTL

