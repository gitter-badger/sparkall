#!/bin/bash
# Starts the databases and loads the BSBM data into them

LOADER=/usr/local/Squerall/sqltonosql_2.12-1.0.0.jar
INPUT=/root/data/input
CONFIG=/root/input/config

# Waits until a command succeeds, for 2 minutes at most
wait_for() {
    local name=$1; shift
    for _ in {1..60}; do
        "$@" &> /dev/null && return
        sleep 2
    done
    echo "$name did not start in time" >&2
    exit 1
}

cassandra -R &> /dev/null &
mongod &> /dev/null &
echo "Hi, MongoDB and Cassandra are starting..."
wait_for MongoDB mongo --quiet --eval 'db.version()'
wait_for Cassandra cqlsh -e 'DESCRIBE KEYSPACES'

echo "***************************Loading data to CSV***************************"
java -jar $LOADER $INPUT/09Person.sql Person $CONFIG

echo "***************************Loading data to Parquet***********************"
java -jar $LOADER $INPUT/10Review.sql Review $CONFIG

echo "***************************Preparing Cassandra DB************************"
cqlsh -e "CREATE KEYSPACE db WITH replication = {'class': 'SimpleStrategy', 'replication_factor': '1'}  AND durable_writes = true;"
cqlsh -e 'CREATE TABLE db.product (nr int PRIMARY KEY, comment text,  label text, producer int, "propertyNum1" int, "propertyNum2" int, "propertyNum3" int, "propertyNum4" int, "propertyNum5" int, "propertyNum6" int, "propertyTex1" text, "propertyTex2" text, "propertyTex3" text, "propertyTex4" text, "propertyTex5" text, "propertyTex6" text, "publishDate" date, publisher int);'

echo "***************************Loading data to Cassandra*********************"
java -jar $LOADER $INPUT/04Product.sql Product $CONFIG

echo "***************************Loading data to MongoDB***********************"
java -jar $LOADER $INPUT/08Offer.sql Offer $CONFIG

echo "***************************Loading data to MySQL*************************"
service mysql start
# The dump creates its own database, benchmark
mysql -u root --password=root < $INPUT/03Producer.sql

echo "***************************Copying CSV and Parquet to HDFS***************"
service ssh start
/usr/local/hadoop/bin/hdfs namenode -format -nonInteractive
/usr/local/hadoop/sbin/start-dfs.sh
/usr/local/hadoop/bin/hdfs dfsadmin -safemode wait
/usr/local/hadoop/bin/hadoop fs -mkdir -p /root/data
/usr/local/hadoop/bin/hadoop fs -put /root/data/person.csv /root/data/review.parquet /root/data/

echo "***************************Preparing Hive and Presto*********************"
mysql -u root --password=root -e "CREATE DATABASE hive; CREATE USER 'hiveuser'@'localhost' IDENTIFIED WITH mysql_native_password BY 'hiveuser'; GRANT ALL PRIVILEGES ON hive.* TO 'hiveuser'@'localhost';"
/usr/local/hive/bin/schematool -initSchema -dbType mysql
/usr/local/hive/bin/hive --service metastore &> /var/log/hive-metastore.log &
wait_for "Hive metastore" bash -c '< /dev/tcp/localhost/9083'

# Columns are in the order of the CSV file
/usr/local/hive/bin/hive -e "CREATE EXTERNAL TABLE IF NOT EXISTS default.person (nr INT, name VARCHAR(200), mbox_sha1sum VARCHAR(200), country VARCHAR(200), publisher INT, publishDate DATE) ROW FORMAT DELIMITED FIELDS TERMINATED BY ',' STORED AS TEXTFILE LOCATION 'hdfs://localhost:9000/root/data/person.csv' TBLPROPERTIES ('skip.header.line.count'='1');"

# This version of Presto does not run on Java 11
PATH=/usr/lib/jvm/java-8-openjdk-amd64/bin:$PATH /usr/local/presto/bin/launcher start
wait_for Presto /usr/local/presto/presto --execute "SELECT 1"
/usr/local/presto/presto --execute "CREATE TABLE hive.default.review (nr int, product int, producer int, person int, reviewDate date, title varchar, text varchar, language varchar, rating1 int, rating2 int, rating3 int, rating4 int, publisher int, publishDate date) with (format = 'parquet', external_location = 'hdfs://localhost:9000/root/data/review.parquet');"

bash /root/welcome.sh
