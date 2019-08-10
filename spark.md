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

### RDD 是如何容错的？

### Reduce 如何获取 Map 任务的输出？

首先有 MapOutputTrackerMaster，MapOutputTracker 用于跟踪 Map 阶段任务的输出状态，此状态便于 Reduce 阶段任务获取、地址及中间输出结果，其内部使用 MapStatuses：HashMap<key, Array[mapStatuses]，维护每个 map 的状态。其中 key 为 shuffileid。MapStatus 维护了 map 输出 block 的地址，所以 Reduce 知道如何从 Map 任务中获取数据。

Driver 和 Executor 处理 MapOutputTrackerMaster 的方式有所不同。

如果当前应用程序是 Driver，则创建 MapOutputTrackerMaster，然后创建 MapOutputTrackerMasterActor，并且注册到 ActorSystem 中。

如果当前应用程序是 Executor，则创建 MapOutputTrackerWorker，并从 ActorSystem 中找到 MapOutputTrackerMasterActor。

无论是 Driver 还是 Executor，最后都由 MapOutputTracker 的属性 trackerActor 持有 MapOutputTrackerMasterActor 的引用。Map 任务的状态正是由 Executor 向持有的 MapOutputTrackerMasterActor 发送消息，将 Map 任务状态同步到 MapOutputTracker 的 MapStatuses。

### Spark Map 端计算结果缓存处理并简述 AppendOnlyMap ？

1. Map 端的聚合是利用 AppendOnlyMap 实现。AppendOnlyMap 是 Spark 自己实现的 Map，只能添加数据，不能 remove。该 Map 使用开放定址法中的二次探测法，不用自带的 HashMap 等应该是节省空间，提高性能。数组中 a[i] = keyi，a[i + 1] = valuei，即用两个位置来存储 kv 对。growThreshold = LOAD_FACTOR * capacity，当添加元素超过该值时，数组会进行 grow，capacity 翻倍，同时所有的 kv 都会进行 rehash 重新分配位置。

    首先，根据 key 的 hash 找到位置，如果目标位置的 key 与要查找的 key 不一样，则使用二次探测法继续查找，直到找到为止。

2. Map 端计算结果缓存处理？结合 shuffle 进行理解
    1. 对计算结果在缓存中执行聚合和排序
    2. map 不使用缓存也不执行聚合和排序，直接写入存储文件
    3. 对计算结果简单缓存

### Spark 任务调度模块？

Spark 应用程序中用户代码是基于 RDD 的一系列操作，这些操作是延迟执行的。在 SparkContext 内部作业的提交是调用 DAGScheduler 的提交接口。DAGScheduler 是面向 stage 的调度，为每个 job 生成 DAG。将作业拆分成具有依赖关系的多个调度阶段（通常根据 shuffle 来划分），每个阶段构建出一组具体的任务，然后以 taskSet 的形式提交给任务调度模块具体执行。DAGScheduler 负责任务的逻辑执行，而 taskScheduler 负责作业的物理调度。包括 job 的提交、取消、获取执行结果、监控调度阶段的状态等。

DAGScheduler 是计算作业与任务之间的依赖关系。DAGScheduler 中作业的发起是通过 submitJob 或者 runJob 开始的。DAGScheduler 是在 SparkContext 初始化中实例化的。DAGScheduler 的事件循环逻辑是通过 Actor System 实现的，内部主要是由偏函数来实现对不同逻辑的处理。

DAGScheduler 启动时，会创建一个 DAGSchedulerEventProcessActor 实例来处理各种 DAGScheduler 事件，主要是利用其 receive 偏函数实现。 DAGSchedulerEventProcessActor 实例会向 ActorSystem 注册。
1. 调度阶段的拆分：当一个 RDD 操作触发提交操作时，DAGScheduler 从 RDD 链的末端开始，遍历整个 RDD 链，划分调度阶段，并决定各个调度阶段的依赖关系。调度阶段的划分以 shuffleDependency 为依据。
2. 调度阶段的提交：在划分阶段可以得到多个调度阶段，其中直接发出作业的调度阶段称为 finalStage。DAGScheduler 从 finalStage 生成一个实例，这两者的调度关系进一步存储在映射表中，以便完成时做一些处理工作。具体过程：首先判断该调用阶段所依赖的父调用阶段的结果是否可用，如果父调用阶段结果都可用，则提交该阶段；否则，则尝试迭代提交当前不可用的父调读阶段。在迭代的过程中，所有由于依赖的调度阶段结果不可用而不能提交的阶段会被放入等待队列，等待提交。当某一个调度阶段完成之后，DAGScheduler 会重新扫描等待队列中的调度阶段，检查它们是否还有依赖的调度阶段没有完成。如果没有，则尝试提交这些调度任务。
3. 任务集的提交：调度阶段的提交最终会转换为一个任务集的提交。DAGScheduler 通过 taskScheduler 提交任务集，这个任务集会触发 taskScheduler 构建一个 taskSetManager 来管理这个任务集的生命周期，负责任务集内部任务的调度。DAGScheduler 阶段的提交到此结束。taskScheduler 会在计算资源的时候，进一步会通过 taskSetManager 调度具体的任务到 Executor 节点上进行运算。taskSetManager 会根据动态本地性调整策略分配任务：如果上一次成功提交任务的时间很长，则会降低本地性的要求，否则提高对本地性的要求。
4. 状态的监控：主要是 taskScheduler 通过一些回调函数通知 DAGScheduler 具体的 Executor 的生命状态。在 DAGScheduler 中是在 receive 偏函数中进行处理的。
5. 任务结果的获取：一个具体的任务在 Executor 中执行完毕之后需要以某种形式返回给 DAGScheduler。对于 finalStage 返回的是运算结果本身。但是其他 stage，返回给 DAGScheduler 的是一些 MapState 对象。MapState 维护着 map 的状态信息，包括 map 输出 block 的地址。下一调度阶段可以根据这些信息获取上一级调度阶段的结果。

### Spark 的存储管理？

通信层架构：每个节点 BlockManager 包含三个部分：BlockManagerMaster、BlockManagerMasterActor、BlockManagerSlaveActor。

每个 Executor 上都有一个 BlockManager，都只负责其自身数据的元信息。而 Driver 端的 BlockManager 维护所有的已注册的 BlockManager 信息以及数据元信息。当 Executor 需要获取非本地数据时，需要向 Driver 发送消息获取所需要的非本地数据。这些信息的传输是通过主从节点的 BlockManagerMasterActor 相互通信，传输相应信息。而 BlockManagerSlaveActor 之间也会互相通信，传输 RDD 控制信息。Executor 在初始化时会向主节点注册，主节点会将收到的 BlockManager 及其自身标识存储在哈希表中。每个 BlockManager 中还包括 BlockManagerWork，监听远程数据块存取请求并处理。

存储层架构：分为 RDD 缓存和 shuffle 缓存。RDD 由不同的分区组成。所有的转换操作都是在分区上进行的。存储是 RDD，又是由不同的数据块组成，本质上分区与数据块是等价的。Spark 存储模块中存取数据的最小管理单元是数据块。Spark 可以在内存和磁盘中对 RDD 进行持久化，因此 memstore 与 diskstore 分别对应了内存和磁盘的存储管理。

RDD 分区与数据块关系：
1. 分区与数据块一一对应
2. 分区与数据块的对应关系是通过名称上的约定进行的。每个 RDD 都有一个唯一的 ID，每个分区有独立的索引，以 ID + 索引号作为数据块名便自然地建立起了分区与块地映射。

### Spark 的存储管理中的 RDD 持久化？

1. RDD 持久化选项
* Memory_only：以非持久化的方式存在于内存（默认）
* Memory_and_disk：以非序列化的方式将 RDD 以 Java 对象的方式存于内存中，当无法容纳时将其存储与磁盘
* Memory_only_ser：以序列化的方式将 RDD 存于内存
* disk_only：将 RDD 分区存储于磁盘

提交作业首次执行时，我们可以调用 RDD 提供的 persist 或者 cache 方法进行操作，再次使用该 RDD 时直接从之前的缓存区获得而无需再次进行计算。

2. 具体选项
* 内存缓存：RDD 中的每一个分区所对应的数据块会被内存缓存 memory store 管理，缓存的内部是一个哈希表：数据块名称为键，值为数据块内容。当内存达到我们设置的阈值时，会执行一些释放内存空间的策略：丢弃数据块或者将数据块存储到磁盘上。若丢弃即直接删除数据块是否会影响 Spark 程序的错误回复机制要看依赖关系的可回溯性。若删除的 RDD 的父 RDD 是可回溯的，则删除后不影响错误恢复，如果此 RDD 本身就是第一个 RDD，且数据无法被回溯，则程序会出错。
* 磁盘缓存：首先数据块会被存储在磁盘中我们设置的目录中，其次，在磁盘中文件的名字与数据块名的映射关系是通过哈希算法得到的。

### Spark 的存储管理中的 shuffle 持久化？

与 RDD 持久化不同之处是：shuffle 持久化必须是在磁盘中；其次，每一个 RDD 基于磁盘的持久化都会有一个文件，而 shuffle 数据块持久化中，数据块表示的是逻辑上的概念。

Shuffle 有两种方式：将 shuffle 数据块映射为文件；将 shuffle 数据块映射成文件中的一段，可以将分时运行的 map 任务产生的 shuffle 数据块合并到同一个文件中，减少 shuffle 文件的总数。

### 说一下 Spark 中的 shuffle 过程？

有三种方式：hash shuffle（后期优化有 consolidated shuffle）、sort shuffle 和 tungsten-sort shuffle。

第一种：HashShuffle 适合的场景是小数据的场景，对小规模数据的处理效率会比排序后的 Shuffle 高。
1. Shuffle 输出的 Map 任务会为每个 Reduce 创建对应的 bucket，Map 产生的结果会根据设置的 partitioner 得到对应的 bucketId，然后填充到相应的 bucket 中去。每个 Map 的输出结果可能包含所有的 Reduce 所需要的数据，所以每个 Map 会创建 R 个 bucket（R 是 Reduce 的个数），M 个 Map 总共会创建 M * R 个 bucket。Map 创建的 bucket 其实对应磁盘上的一个文件，Map 的结果写到每个 bucket 中其实就是写到那个磁盘文件中，这个文件也被称为 blockFile，是 Disk Block Manager 管理器通过文件名的 Hash 值对应到本地目录的子目录中创建的。每个 Map 要在节点上创建 R 个磁盘文件用于结果输出，Map 的结果是直接输出到磁盘文件上的。
2. 有一种对 hash shuffle 的优化是 consolidation shuffle，将 shuffle 数据映射成文件中的一段。这样就可以减少文件的数量。在 consolidation shuffle 中每个 bucket 并非对应一个文件，而是对应文件中的一个 segment 部分。此时有两种方案：1）将内存中的数据按每个 partition 创建一个临时文件，最后溢出到分区文件中后合并；2）在内存中排序合并。Job 的 map 在某个节点上第一次执行，为每个 reduce 创建 bucket 对应的输出文件，把这些文件组织成 shuffleFileGroup，当这次 map 执行完之后，这个 ShuffleFileGroup 可以释放为下次循环利用；当又有 Map 在这个节点上执行时，不需要创建新的 bucket 文件，而是在上次的 ShuffleFileGroup 中取得已经创建的文件继续追加写一个 segment；当前次 map 还没执行完，ShuffleFileGroup 还没有释放，这时如果有新的 map 在这个节点上执行，无法循环利用这个 ShuffleFileGroup，而是只能创建新的 bucket 文件组成新的 ShuffleFileGroup 来写输出。

Reduce 去拖 Map 的输出数据，Spark 提供了两套不同的拉取数据框架：通过 socket 连接去拉取；使用 netty 框架去取数据。Reduce 拖过来的数据会放在一个 HashMap 中，HashMap 中存储的也是 <key, value> 对，key 是 Map 输出的 key，Map 输出对应这个 key 的所有 value 组成 HashMap 的 value。Spark 将 shuffle 取过来的每一个 <key, value> 对插入或者更新到 HashMap 中，来一个一个处理。HashMap 全部放在内存中。

Shuffle 取过来的数据全部放在内存中，对于数据量比较小或者已经在 Map 端做过合并处理的 Shuffle 数据，占用内存空间不会太大，但是对于比如 group by key 这样的操作，Reduce 需要得到 key 对应的所有 value，并将这些 value 组成一个数组放入内存中，这样当数据量比较大时，就需要较多内存。

Spark 意识到在处理数据规模远大于内存空间时所带来的不足，引入了一个具有外部排序的方案。Shuffle 过来的数据先放入内存中，当内存中存储的 <key, value> 对超过 1000 并且内存使用超过 70% 时，判断节点上可用内存如果还足够，则把内存缓冲区大小翻倍，如果可用内存不再够了，则把内存中的 <key, value> 对排序然后写到磁盘文件中。最后把内存缓冲区的数据排序后和那些磁盘文件组成一个最小堆，每次从最小堆中读取最小的数据，这个和 MapReduce 中的 merge 过程类似。

第二种：sorted based shuffle
1. 首先每个 ShuffleMapTask 不会为每个 Reducer 单独生成一个文件，相反，Sorted-based shuffle 会把 Mapper 中每个 ShuffleMapTask 所有的输出数据 Data 只写到一个文件中。因为每个 ShuffleMapTask 中的数据会被分类，所以 Sorted-based Shuffle 使用了 index 文件存储具体 ShuffleMapTask 输出数据在同一个 Data 文件中
2. 基于 Sort-based 的 Shuffle 会在 Mapper 中的每一个 ShuffleMapTask 中产生两个文件：Data 文件和 Index 文件，其中 Data 文件是存储当前 Task 的 Shuffle 输出的。而 Index 文件中则存储了 Data 文件中的数据通过 Partitioner 的分类信息，此时下一个阶段的 Stage 中的 Task 就是根据这个 Index 文件获取自己所要抓取的上一个 Stage 中的 ShuffleMapTask 产生的数据的，Reducer 就是根据 Index 文件来获取属于自己的数据。

ExternalSorter 是 Spark 的 sort 形式的 shuffle 实现的关键。Sort-based Shuffle 使用它，把 RDD 分区中的数据写入文件。这个类用于对一些 (K, V) 类型的 key-value 对进行排序，如果需要就进行 merge，产生的结果是一些 (K, C) 类型的 key-combiner 对。combiner 就是对同样 key 的 value 进行合并的结果。它首先使用一个 Partitioner 来把 key 分到不同的 partition，然后，如果有必要的话，就把每个 partition 内部的 key 按照一个特定的 Comparator 来进行排序，输出到文件，其中不同的 partition 位于这个文件的不同区域（在字节层面上每个分区是连续的，会有 index 文件存储这个位置信息），这样就适用于 shuffle 时对数据的抓取。把输出的 kv 对写到一个文件，在文件内部，kv 对按照 partition ID 排序，如果需要的话，就对每个 partition 内部的 kv 排序，这个功能是 hash shuffle 不具有的。

默认 Sort-based Shuffle 的几个缺陷：
1. 如果 Mapper 中 Task 的数量过大，依旧会产生很多小文件，此时在 Shuffle 传递数据的过程中到 Reducer 端，reduce 会需要同时打开大量的记录来进行反序列化，导致大量的内存消耗和 GC 的巨大负担，造成系统缓慢甚至崩溃
2. 如果需要在分片内也进行排序的话，此时需要进行 Mapper 端和 Reducer 端的两次排序。

涉及问题：

第三种： sorted based Tungsten