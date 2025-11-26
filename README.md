# Apache Airflow Providers OpenLineage

**版本**: 1.6.0+001

**发布**: Apache Airflow OpenLineage Provider 定制版本，主要增强了 Airflow Dataset 的集成支持和命名空间管理功能

## 简介

这是 Apache Airflow 的 OpenLineage Provider 包，用于在 Airflow 中集成 OpenLineage 数据血缘追踪功能。本版本基于官方 1.6.0 版本进行了定制化增强，经过测试适用于airflow2.8.4，其他版本未做测试

[OpenLineage](https://openlineage.io/) 是一个开放的数据血缘追踪标准，用于收集和存储数据管道的元数据信息。

### 重要说明

**本 Provider 需要与本仓库中的 `marquez-airflow` 项目配合使用**，才能完整实现数据血缘追踪和可视化功能。

- **apache-airflow-providers-openlineage**: 负责从 Airflow 中提取和发送 OpenLineage 事件
- **marquez-airflow**: 负责接收、存储和展示数据血缘信息（提供 Web UI 界面）

两者配合使用可以实现完整的数据血缘追踪解决方案。以下是优化后的 Web UI 界面效果：

![优化后的 Web UI 界面 - Flow 视图](./newflow.jpg)

![优化后的 Web UI 界面 - Dataset 视图](./newdataset.jpg)

## 安装

### 前置要求

在使用本 Provider 之前，需要确保：

1. **Airflow 环境**: Airflow 2.8.4（已测试），其他版本未做测试
2. **marquez-airflow 服务**: 需要部署并运行仓库中的 `marquez-airflow` 项目，用于接收和展示 OpenLineage 事件

### 安装步骤

**1. 安装本 Provider**

在已安装 Airflow 2.8.4 的环境中，可以通过以下方式安装：

```bash
pip install dist/apache_airflow_providers_openlineage-1.6.0+001-py3-none-any.whl
```

**2. 部署 marquez-airflow**

请参考仓库中的 `marquez-airflow` 项目文档进行部署和配置。确保 marquez-airflow 服务正常运行并可以接收 OpenLineage 事件。

**3. 配置 OpenLineage 连接**

在 `airflow.cfg` 中配置 OpenLineage 传输方式，指向 marquez-airflow 服务：

```ini
[openlineage]
transport = {"type": "http", "url": "http://marquez-airflow:5000", "endpoint": "api/v1/lineage"}
```

或使用环境变量：

```bash
export OPENLINEAGE_URL=http://marquez-airflow:5000
```

### Python 版本支持（经过测试）

- Python 3.10

## 版本变更历史

### 版本 1.6.0+001 (当前版本)

#### 新增功能

1. **Airflow Dataset 支持** (Airflow 2.4+)
   - 在 `ExtractorManager.convert_to_ol_dataset()` 中添加了对 Airflow Dataset 对象的支持
   - 支持将 Airflow Dataset 对象转换为 OpenLineage Dataset
   - 自动从 Dataset URI 的 scheme 中提取命名空间
   - 兼容旧版本 Airflow（< 2.4），自动处理 ImportError

2. **DAG 级别命名空间配置**
   - 在 `get_dag_namespace()` 函数中添加了 DAG 级别的命名空间支持
   - 支持通过 `DAG.params` 和 `DAG.default_args` 配置命名空间
   - 优先级: DAG 配置 > 全局配置 > 默认值

3. **Dataset URI Scheme 命名空间提取**
   - 从 Dataset URI 的 scheme 部分自动提取命名空间
   - 例如: `yike://path/to/data` 会自动使用 `yike` 作为命名空间
   - 如果 URI 没有 scheme，则回退到全局配置

#### 技术实现

- **文件**: `airflow/providers/openlineage/extractors/manager.py`
  - 添加了 Airflow Dataset 类型检查和转换逻辑（第 271-305 行）
  - 支持从 Dataset URI scheme 提取命名空间

- **文件**: `airflow/providers/openlineage/plugins/adapter.py`
  - 增强了 `get_dag_namespace()` 函数（第 89-112 行）
  - 添加了 `_extract_namespace_from_mapping()` 辅助函数（第 59-86 行）
  - 支持从 DAG params 和 default_args 中提取命名空间

#### 使用示例

**1. 使用 Airflow Dataset**

```python
from airflow import DAG
from airflow.datasets import Dataset
from airflow.operators.python import PythonOperator

# 定义 Dataset，URI 中的 scheme 会自动作为 namespace
my_dataset = Dataset("yike://path/to/data")

def process_data():
    # 处理数据
    pass

with DAG("example_dag", schedule=[my_dataset]):
    task = PythonOperator(
        task_id="process",
        python_callable=process_data,
        outlets=[my_dataset]  # 输出数据集
    )
```

**2. DAG 级别命名空间配置**

```python
from airflow import DAG
from airflow.operators.bash import BashOperator

# 方式 1: 通过 params
dag = DAG(
    "example_dag",
    params={"openlineage_namespace": "my_namespace"}
)

# 方式 2: 通过 default_args
dag = DAG(
    "example_dag",
    default_args={"openlineage_namespace": "my_namespace"}
)
```

## 命名空间 (Namespace) 配置优先级

本版本支持多层次的命名空间配置，优先级从高到低如下：

### 优先级顺序

1. **DAG.params['openlineage_namespace']** (最高优先级)
   - DAG 级别的 params 配置
   - 示例: `DAG("dag_id", params={"openlineage_namespace": "namespace1"})`

2. **DAG.default_args['openlineage_namespace']**
   - DAG 级别的 default_args 配置
   - 示例: `DAG("dag_id", default_args={"openlineage_namespace": "namespace2"})`

3. **Dataset URI Scheme** (仅适用于 Airflow Dataset 转换)
   - 从 Dataset URI 的 scheme 部分自动提取
   - 示例: `Dataset("yike://path/to/data")` → namespace: `yike`
   - 注意: 此优先级仅适用于通过 `ExtractorManager.convert_to_ol_dataset()` 转换 Airflow Dataset 时

4. **全局配置**
   - `airflow.cfg` 中的 `[openlineage] namespace` 配置
   - 环境变量 `OPENLINEAGE_NAMESPACE`
   - 两者等效，环境变量优先级略高于配置文件

5. **默认值 'default'** (最低优先级)
   - 当以上所有配置都不存在时使用

### 优先级说明

- **DAG 级别配置优先于全局配置**: 如果 DAG 中设置了 `params` 或 `default_args` 的 `openlineage_namespace`，将优先使用 DAG 级别的配置，忽略全局配置
- **params 优先于 default_args**: 如果同时设置了 `params` 和 `default_args`，优先使用 `params` 中的配置
- **Dataset URI Scheme 的特殊性**: 当转换 Airflow Dataset 对象时，如果 Dataset URI 包含 scheme（如 `yike://...`），会优先使用 scheme 作为 namespace；如果 URI 没有 scheme，则回退到 DAG 级别或全局配置
- **全局配置作为兜底**: 当没有 DAG 级别配置时，使用全局配置；如果全局配置也不存在，则使用默认值 `default`

### 配置示例

**示例 1: DAG 级别配置（最高优先级）**

```python
from airflow import DAG

# 方式 1: 通过 params（优先级最高）
dag1 = DAG(
    "dag1",
    params={"openlineage_namespace": "team_a"}
)

# 方式 2: 通过 default_args（优先级次之）
dag2 = DAG(
    "dag2",
    default_args={"openlineage_namespace": "team_b"}
)

# 如果同时设置，params 优先
dag3 = DAG(
    "dag3",
    params={"openlineage_namespace": "team_c"},  # 这个会被使用
    default_args={"openlineage_namespace": "team_d"}  # 这个会被忽略
)
```

**示例 2: Dataset URI Scheme 配置**

```python
from airflow.datasets import Dataset

# Dataset URI 包含 scheme，会自动使用 scheme 作为 namespace
dataset1 = Dataset("yike://data/path")  # namespace: yike

# Dataset URI 不包含 scheme，回退到 DAG 或全局配置
dataset2 = Dataset("/data/path")  # namespace: 使用 DAG 或全局配置
```

**示例 3: 全局配置（兜底方案）**

```ini
# airflow.cfg
[openlineage]
namespace = global_namespace
```

或

```bash
export OPENLINEAGE_NAMESPACE=global_namespace
```

## 配置示例

### 基础配置 (airflow.cfg)

```ini
[openlineage]
# 启用/禁用 OpenLineage
disabled = False

# 全局命名空间
namespace = my_airflow_instance

### 环境变量配置

```bash
export OPENLINEAGE_NAMESPACE=my_namespace
export OPENLINEAGE_URL=http://localhost:5000
export OPENLINEAGE_DISABLED=false
```

## 文档链接

- [官方文档](https://airflow.apache.org/docs/apache-airflow-providers-openlineage/1.6.0/)
- [变更日志](https://airflow.apache.org/docs/apache-airflow-providers-openlineage/1.6.0/changelog.html)
- [OpenLineage 官网](https://openlineage.io/)

## 许可证

Apache License 2.0

## 贡献

本项目基于 Apache Airflow Providers OpenLineage 1.6.0 版本定制开发。

## 联系方式

- GitHub 仓库: `git@github.com:jimmycheng603/apache_airflow_providers_openlineage-1.6.0.git`
- Apache Airflow 官方仓库: https://github.com/apache/airflow

