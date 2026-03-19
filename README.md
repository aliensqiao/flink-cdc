**注：**

​	***此次部署为 mysql to mysql 演示版本，基于Linux部署，单节点，本地checkpoint，目的是演示整个同步流程***

​	新增 flink-cdc-pipeline-connector-mysql-sink，官方插件未能支持目标端到mysql



# 环境说明

| 部署模式 | Starting a Standalone Cluster (Session Mode) |      |
| -------- | -------------------------------------------- | ---- |
| Java版本 | **Java 1.8.x** 或更高版本                    |      |

# 版本对照表

```
https://nightlies.apache.org/flink/flink-cdc-docs-release-3.4/docs/connectors/pipeline-connectors/overview/?utm_source=chatgpt.com
```



| 组件                           | 版本            | 下载链接                                         |
| ------------------------------ | --------------- | ------------------------------------------------ |
| flink                          | v1.20.3         | https://archive.apache.org/dist/flink/           |
| flink-cdc                      | flink-cdc-3.5.0 | https://github.com/apache/flink-cdc/releases     |
| MySQL 连接器 Java              | 8.0.27          | https://repo1.maven.org/maven2/org/apache/flink/ |
| MySQL 流水线source连接器 3.5.0 | 3.5.0           | https://repo1.maven.org/maven2/org/apache/flink/ |
| MySQL 流水线sink连接器         | **              | 自编译                                           |



## ⚠️ 3.5.0 官方根本没有 JDBC Pipeline Connector！

查看 Flink CDC 3.5.0 的官方 Pipeline Connector 列表 [GitHub](https://github.com/apache/flink-cdc/releases)，只有这些：

- MySQL、Doris、StarRocks、Kafka、Paimon、Elasticsearch、OceanBase、MaxCompute、**Iceberg**、PostgreSQL、Fluss

**没有 JDBC Pipeline Connector**，历史版本（3.1~3.5）均未发布过 `flink-cdc-pipeline-connector-jdbc`

这意味着**你目前的方案（用 `sink: type: jdbc` 做 Pipeline sink 同步到 MySQL）根本不被官方支持**。



**从零写一个 MySQL Pipeline Sink Connector**，直接基于 StarRocks 的结构改造，用 JDBC 连接 MySQL。

核心需要实现 4 个类：

- `MySqlDataSinkFactory` - 工厂类，让 CDC 识别 `type: mysql-jdbc`

- `MySqlDataSink` - Sink 主体

- `MySqlDataSinkOptions` - 配置项

- `MySqlMetadataApplier` - 处理建表/改表 DDL

  

需要的文件有: [git clone git@github.com:aliensqiao/flink-cdc.git](https://github.com/aliensqiao/flink-cdc/tree/master/flink-cdc-pipeline-connector-mysql-sink)

```
1. pom.xml
	MySQL Pipeline Sink Connector pom.xml
	
2. MySqlDataSinkOptions.java
	配置项定义
	
3. MySqlMetadataApplier.java
	处理 DDL 变更：建表、加列、删列等
	
4. MySqlEventWriter.java
	处理数据写入：INSERT/UPDATE/DELETE
	
5. MySqlDataSink.java
	DataSink 主体
	
6. MySqlDataSinkFactory.java
	工厂类，CDC Pipeline 通过 SPI 发现它
	
7. SPI 注册文件
```



# 部署flink-cdc

## 1:将cdc放置到flink的家目录

```
# mv flink-cdc-3.5.0 /data/flink-2.1

# tree -L 1 /data/flink-2.1
/data/flink-2.1
├── bin
├── checkpoints
├── conf
├── examples
├── flink-cdc-3.5.0
├── lib
├── LICENSE
├── licenses
├── log
├── NOTICE
├── opt
├── plugins
├── README.txt
└── savepoints

# tree -L 1 /data/flink-2.1/flink-cdc-3.5.0/
/data/flink-2.1/flink-cdc-3.5.0/
├── bin
├── conf
├── lib
├── LICENSE
├── log
└── NOTICE
```



## 2:修改配置文件

```shell
# 全局配置文件  https://github.com/aliensqiao/flink-cdc/blob/master/config.yaml
cp config.yaml /data/flink-2.1/conf

# 任务同步文件 https://github.com/aliensqiao/flink-cdc/blob/master/mysql-to-mysql.yaml
cp mysql-to-mysql.yaml /data/flink-2.1/flink-cdc-3.5.0/conf/
```



## 3:启动flink

暂时不能运行任务报错，需要先自编译一个mysql sink

```shell
#启动flink
$ /data/flink-2.1/bin/start-cluster.sh

#执行任务
$ cd /data/flink-2.1/flink-cdc-3.5.0/
$ ./bin/flink-cdc.sh --flink-home /data/flink-2.1 conf/mysql5-to-mysql5-d.yaml 2>&1

#查看任务
$ /data/flink-2.1/bin/flink list

#关闭集群
$ /data/flink-2.1/bin/stop-cluster.sh
```



## 4:配置UI界面

```
server {
        listen  80;
        listen  443 ssl;
        server_name flink.xxx.com;
        client_max_body_size 2G;
        ssl_certificate /etc/letsencrypt/live/xxx.com/fullchain.pem;
        ssl_certificate_key /etc/letsencrypt/live/xxx.com/privkey.pem;
        access_log /var/log/nginx/flink.access.log;
        error_log /var/log/nginx/flink.error.log;

        location / {
                include /etc/nginx/conf.d/whitelist.conf;
                proxy_redirect off;
                proxy_set_header Host $http_host;
                proxy_set_header X-Forwarded-For $proxy_add_x_forwarded_for;
                proxy_set_header X-Forwarded-Proto $scheme;
                proxy_set_header X-Forwarded-Protocol $scheme;
                proxy_set_header X-Url-Scheme $scheme;
                proxy_ssl_verify off;
                proxy_pass  http://192.168.1.213:8081;
        }
}
```



# 编译sink

目录结构

```
~/flink-src/flink-cdc-pipeline-connector-mysql-sink/
└── src/
    └── main/
        ├── java/
        │   └── org/
        │       └── apache/
        │           └── flink/
        │               └── cdc/
        │                   └── connectors/
        │                       └── mysql/
        │                           └── sink/
        │                               ├── MySqlDataSinkFactory.java
        │                               ├── MySqlDataSink.java
        │                               ├── MySqlDataSinkOptions.java
        │                               ├── MySqlMetadataApplier.java
        │                               └── MySqlEventWriter.java
        └── resources/
            └── META-INF/
                └── services/
                    └── org.apache.flink.cdc.common.factories.DataSinkFactory
```



第一步：把 flink-cdc 的核心 jar 安装到本地 Maven 仓库

注意：`flink-cdc-dist-3.5.0.jar` 是个 fat jar，包含了 common 和 composer 的所有类，所以两个都指向它。

```
# 安装 flink-cdc-common
mvn install:install-file \
  -Dfile=/data/flink-2.1/flink-cdc-3.5.0/lib/flink-cdc-dist-3.5.0.jar \
  -DgroupId=org.apache.flink \
  -DartifactId=flink-cdc-common \
  -Dversion=3.5.0 \
  -Dpackaging=jar

# 安装 flink-cdc-composer
mvn install:install-file \
  -Dfile=/data/flink-2.1/flink-cdc-3.5.0/lib/flink-cdc-dist-3.5.0.jar \
  -DgroupId=org.apache.flink \
  -DartifactId=flink-cdc-composer \
  -Dversion=3.5.0 \
  -Dpackaging=jar
```



第二步：编译

```
cd ~/flink-src/flink-cdc-pipeline-connector-mysql-sink
mvn clean package -DskipTests
```



第三步：部署 jar

```
cp ~/flink-src/flink-cdc-pipeline-connector-mysql-sink/target/flink-cdc-pipeline-connector-mysql-sink-3.5.0.jar \
   /data/flink-2.1/flink-cdc-3.5.0/lib/

# 确认
ls /data/flink-2.1/flink-cdc-3.5.0/lib/
```



# 启动任务

```
$ cd /data/flink-2.1/flink-cdc-3.5.0/
$ ./bin/flink-cdc.sh --flink-home /data/flink-2.1 conf/mysql5-to-mysql5-d.yaml 2>&1

$ /data/flink-2.1/bin/flink list
```





