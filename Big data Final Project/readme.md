# How to run this program？



### Step 1: Copy and pair the public key of the master node to all nodes (include the master nodes itself)

```
mkdir -p ~/.ssh
chmod 700 ~/.ssh

echo "Your Master Node Public Key" >> ~/.ssh/authorized_keys

chmod 600 ~/.ssh/authorized_keys
```



### Step 2: At the master node, run the following command to start the hdfs

```
stop-dfs.sh
sleep 3

rm -f /tmp/hadoop-jiangchufengjcf-*.pid
ssh worker-node-1 "rm -f /tmp/hadoop-jiangchufengjcf-*.pid"
ssh worker-node-2 "rm -f /tmp/hadoop-jiangchufengjcf-*.pid"

jps | grep -E "NameNode|DataNode|SecondaryNameNode"

hdfs namenode -format
ssh worker-node-1 "rm -rf ~/hadoop/datanode/*"
ssh worker-node-2 "rm -rf ~/hadoop/datanode/*"

start-dfs.sh
hdfs dfsadmin -report | grep -E "Live datanodes|Configured Capacity"
```



### Step 3: At the master node, prepare the initial blacklist

```
 mkdir -p data

cat > data/blacklist.csv << EOF
username,is_blacklisted
tom,true
jerry,true
alice,false
bob,true
mike,false
chufeng,true
heng,false
zhewen,false
evil_user,true
EOF

hdfs dfs -mkdir -p /data
hdfs dfs -put data/blacklist.csv /data/
hdfs dfs -ls /data/blacklist.csv
```



### Step 4:  At Master node, using a python script to help listening the port of 9999

```
python ~/spark_bridge.py
```



### Step 5: Using another master node, submit the Spark job and for observation

```
~/submit_spark_app.sh
```



### Step 6: At the worker node, connect to the master node using port 999

```
nc master-node 9999
```



Then, you can input the user name mimic the user clicking. Or run the python script to mimic large volume user clicking

```
python attest_attack.py
```





