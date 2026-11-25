# 快速开始

Go 1.26 和 MySQL 8.4 用于构建与运行。以下命令从一个新建的库启动网关、三个存储节点和维护进程。各进程使用独立目录。

## 创建数据库和第一个租户

以下 SQL 例子以同机部署为前提。账号主机和密码按部署环境填写。

```sql
CREATE DATABASE object_storage CHARACTER SET utf8mb4 COLLATE utf8mb4_0900_bin;
CREATE USER 'os_migrate'@'127.0.0.1' IDENTIFIED BY '<migration-password>';
CREATE USER 'os_runtime'@'127.0.0.1' IDENTIFIED BY '<runtime-password>';
GRANT ALL PRIVILEGES ON object_storage.* TO 'os_migrate'@'127.0.0.1';
GRANT SELECT, INSERT, UPDATE, DELETE ON object_storage.* TO 'os_runtime'@'127.0.0.1';
```

在项目目录构建程序，使用迁移账号初始化结构，然后切换到业务账号。

```sh
mkdir -p bin
go build -trimpath -o ./bin/object-storage ./cmd/object-storage
export OBJECT_STORAGE_MYSQL_DSN='os_migrate:<migration-password>@tcp(127.0.0.1:3306)/object_storage'
./bin/object-storage migrate
export OBJECT_STORAGE_MYSQL_DSN='os_runtime:<runtime-password>@tcp(127.0.0.1:3306)/object_storage'
export OBJECT_STORAGE_CLUSTER_KEY="$(openssl rand -hex 32)"
./bin/object-storage tenant-create example-tenant 1073741824
./bin/object-storage credential-create -ttl 8h example-tenant admin example-admin
```

通过受限终端环境将返回的 `token` 配置为 `OBJECT_STORAGE_ACCESS_TOKEN`。记录凭据 ID 供撤销。网关和维护进程需要持久保存的集群密钥。

```sh
./bin/object-storage bucket-create -replicas 2 -quorum 2 -retention 604800 archive-files
./bin/object-storage node-register -zone rack-a -capacity 2147483648 storage-a http://127.0.0.1:8091
./bin/object-storage node-register -zone rack-b -capacity 2147483648 storage-b http://127.0.0.1:8092
./bin/object-storage node-register -zone rack-c -capacity 2147483648 storage-c http://127.0.0.1:8093
```

## 启动服务

每行运行在独立终端或服务单元中。节点只接收自己的单节点令牌，网关及维护进程使用集群密钥派生各节点的令牌。

```sh
OBJECT_STORAGE_NODE_TOKEN="$(./bin/object-storage node-token storage-a)" ./bin/object-storage node -listen 127.0.0.1:8091 -data ./data/a
OBJECT_STORAGE_NODE_TOKEN="$(./bin/object-storage node-token storage-b)" ./bin/object-storage node -listen 127.0.0.1:8092 -data ./data/b
OBJECT_STORAGE_NODE_TOKEN="$(./bin/object-storage node-token storage-c)" ./bin/object-storage node -listen 127.0.0.1:8093 -data ./data/c
./bin/object-storage gateway -listen 127.0.0.1:8080 -spool ./spool/gateway
./bin/object-storage maintenance -spool ./spool/maintenance
```

以系统服务部署时单独注入环境变量，并按服务账号设置目录权限。跨主机部署时给节点和网关各配置证书，注册节点的 URL 使用网关及维护进程可验证的 HTTPS 主机名。

## 验证第一版对象

```sh
printf 'object storage quick start\n' > sample.txt
./bin/object-storage put -if-version 0 archive-files examples/sample.txt sample.txt
./bin/object-storage list -prefix examples/ archive-files
./bin/object-storage get archive-files examples/sample.txt received.txt
./bin/object-storage usage
```

`put` 在标准错误输出会话 ID，中断后传入原 `-upload-id` 续传，使用同一份文件、分片大小和目标版本条件。`get` 核对完整文件的 SHA-256 后发布至空闲路径。目标文件系统需支持同目录硬链接。

打开 `http://127.0.0.1:8080/`，用同一令牌访问上传进度、历史版本、副本状态、容量与审计。Windows 可直接运行[隔离示例](../scripts/test-mysql.ps1)。
