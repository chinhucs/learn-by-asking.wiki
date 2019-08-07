### 直接看知识点，未免感觉枯燥，通过提出一系列问题，然后去搜索、思考，然后得到解答，或许更有意思。

### 说一下 Spark 中的基本工作流程？

Spark 的应用分为任务调度和任务执行两个部分，所有的 Spark 应用程序都离不开 SparkContext 和 Executor 两部分。Executor 负责执行任务，运行 Executor 的节点称为 Worker 节点，SparkContext 由用户程序启动，通过资源调度模块和 Executor 通信。

具体来说，以 SparkContext 为程序运行的总入口，在 SparkContext 的初始化过程中，Spark 会分别创建 DAGScheduler 作业调度和 TaskScheduler 任务调度两级调度模块。

Spark 中的一些基本概念

![spark结构示意图](https://github.com/chinhucs/learn-by-asking/blob/master/img/spark-structure.png)
1. Application:用户基于 spark 构建的应用程序，由一个 Driver 和多个 Excutor 组成。 
2. Application jar:将用户基于 spark 的代码打包成的 jar 包。 
3. Driver program:运行 application 的 main() 函数并自动创建 SparkContext。通常 SparkContext 代表 driver program。 
4. Cluster Manager:负责获取集群资源的外部服务（如 standalone 模式的 Master 和 yarn 模式的 RM）。 
5. Deploy mode:运行模式，如 standalone 模式，yarn 模式，local 模式，mesos 模式。 
6. Excutor:为某个 Application 运行在 worker node 上的一个进程（如 standalone 模式的 Worker 和 yarn 模式的 NM）。该进程负责运行 task 并负责将数据存储在内存或者硬盘上，每个 application 都有自己独立的 executors。 
7. Task：executor 上执行的最小的工作单元。 
8. Job:可以被拆分成多个task 并行计算的单元，一般为 spark action 触发的一次执行作业。 
9. Stage:一个 job 被拆分成许多的 Stage，一个 Stage 包含多个 Task，Stage 是提交作业的最小单位，Stage 之间彼此依赖。

1个 action 会触发 1 个 job，1 个 job 包含 n 个 stage，每个 stage 包含 n 个 task，1 个 executor 上执行 n 个 task，一个 Application 是由一个 driver 程序和 n 个 executor 组成。提交的时候，通过 Cluster Manager 和 Deploy mode 控制。

Spark 运行流程

![Spark运行流程](https://github.com/chinhucs/learn-by-asking/blob/master/img/spark-run-process.png)
1. 构建 Spark Application 的运行环境（启动 SparkContext ），SparkContext 向资源管理器（可以是 Standalone、Mesos 或 YARN ）注册并申请运行 Executor 资源；
2. 资源管理器分配 Executor 资源并启动 StandaloneExecutorBackend，Executor 运行情况将随着心跳发送到资源管理器上；
3. SparkContext 构建成 DAG 图，将 DAG 图分解成 Stage，并把 Taskset 发送给 Task Scheduler。Executor 向 SparkContext 申请 Task，Task Scheduler 将 Task 发放给 Executor 运行同时 SparkContext 将应用程序代码发放给 Executor。
4. Task 在 Executor 上运行，运行完毕释放所有资源。


### 说一下 Spark 的运行模式？

1. Local：本地模式，使用 n 线程
2. Local Cluster：伪分布式模式，可以开启多个虚拟节点
3. standalone 模式：部署 Spark 到相关节点
4. mesos 模式：部署 Spark 与 mesos 到相关节点
5. yarn 模式：部署 Spark 与 yarn 到相关节点