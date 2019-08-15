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

### 请说以下 Spark 的 RDD？

RDD，Resilient Distributed Datasets（弹性分布式数据集）。总体上来说，每个 Spark 应用程序都包含一个驱动器（driver）程序，驱动器程序运行用户的 main 函数，并在集群上执行各种并行操作。Spark 最重要的一个抽象概念就是弹性分布式数据集（resilient distributed dataset – RDD）, RDD 是一个可分区的元素集合，这些元素分布在集群的各个节点上，并且可以在这些元素上执行并行操作。RDD 通常是通过 HDFS（或者 Hadoop 支持的其它文件系统）上的文件，或者驱动器中的 Scala 集合对象来创建或转换得到；其次，用户也可以请求 Spark 将 RDD 持久化到内存里，以便在不同的并行操作里复用之；最后，RDD 具备容错性，可以从节点失败中自动恢复。

RDD 是一个粗粒度的操作数据（即对于很多相同的数据项使用同一种操作，如 map/filter/join），每一个 RDD 分区的多少涉及对这个 RDD 进行并行计算的粒度，每一个 RDD 分区的计算操作都在一个单独的任务中被执行。对于每一个 RDD 的计算都是以分区为单位的。RDD 存在两种依赖关系：窄依赖和宽依赖。

窄依赖：每一个父 RDD 的分区只能被子 RDD 的一个分区使用。换句话说，父 RDD 中，一个分区内的数据是不能被分割的，必须整个交付给子 RDD 中的一个分区。

宽依赖：每一个父 RDD 的分区可以被子 RDD 的多个分区使用，会产生 shuffle。因为父 RDD 中一个分区内的数据会被分割，发送给子 RDD 的所有分区，因此宽依赖也意味着父 RDD 与子 RDD 之间存在着 Shuffle 过程。

Spark 中之所以明确指定有窄依赖和宽依赖，是因为：
1. 窄依赖可以是作业以流水线的形式执行，相反的宽依赖，则需要首先计算好所有父分区数据，然后在节点之间进行 Shuffle，这与 MapReduce 类似。
2. 对于窄依赖，计算节点失效后恢复更加有效，只需要重新计算父节点的一个分区即可，相反，宽依赖需要计算父 RDD 的多个分区重新计算，代价较大。

RDD 的分区函数：HashPartitioner() 与 RangePartitioner()，且 partitioner 这个属性只存在于 key, value 类型的 RDD 中。

### 自己实现一个 RDD，需要实现哪些函数或者部分？

RDD 由以下几个主要部分组成：
* partitions：partition 集合，一个 RDD 中有多少 data partition
* dependencies：RDD 依赖关系，即对其他 RDD 的依赖列表
* compute（partition）：对于给定的数据集，需要做哪些计算，针对每个 partition 的计算函数，即同一个 RDD 的每个切片的数据使用相同的计算函数。
* prefferredLocations：对于 data partition 的位置偏好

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

涉及问题：Sorted-based Shuffle：会产生 2 * M（M 代表了 Mapper 阶段中并行的 Partition 的总数量，其实就是 ShuffleMapTask 的总数量）个 Shuffle 临时文件。

Shuffle 产生的临时文件的数量的变化一次为：
* Basic Hash Shuffle：M * R
* Consalidate 方式的 Hash Shuffle：C * R
* Sort-based Shuffle：2 * M

第三种： sorted based Tungsten

Tungsten-sort 是对普通 sort 的一种优化，排序的不是内容本身，而是内容序列化后字节数组的指针（元数据），把数据的排序转变为了指针数组的排序，实现了直接对序列化后的二进制数据进行排序。由于直接基于二进制数据进行操作，所以在这里没有序列化和反序列化的过程。内存的消耗大大降低，相应的，会极大地减少 GC 的开销。

要做到这种，JVM 的内存管理结构无法完成，所以提出了 Page 的概念。

Page 是由 block 组成的，我们先看一下 Block 的结构，可以看到，除了记录 page 编号外，Block 内部组成是 MemoryLocation。数据一旦进来，就使用 shuffle write 进行序列化，在序列化的二进制的基础上进行排序，这样就可以减少内存的 GC。这种优化需要我们的序列化器可以在不反序列化的情况下重新排序。

当且仅当下面条件都满足时，才会使用新的 Shuffle 方式：
* Shuffle dependency 不能带有 aggregation 或者输出需要排序
* Shuffle 文件的数量不能大于 16777216
* 序列化时，单条记录不能大于 128MB

可以看到，能使用的条件还是挺苛刻的。在写入的过程中，单条记录不能超过 128M，因为每个 page 的最大大小即为 128M。Shuffle 文件的数量：是 partition 的限制，前面的数字 16777216 就是来源于 partition number 使用 24 bit 表示的。

### 说一下 Spark Streaming ？

Sparm Streaming 抽象了离散数据流 DStream，DStream 包括了一组连续的 RDD。这一组连续的 RDD 代表了连续的流式数据。DStream 可以通过实时的输入数据构建，也可以通过 DStream 转化得到。这些 RDD 代表着不同时间段的数据集，我们对 DStream 的各种操作最终会映射到内部的 RDD 上。

Sparm Streaming 中最为重要的是批处理间隔，指的是 Sparm Streaming 以多少时间间隔为单位处理数据。Sparm Streaming 处理数据的单位是一批而不是一条，但是数据的采集确实一条一条进行的，批处理间隔决定了任务提交的频率以及数据处理的延迟。Sparm Streaming 中比较重要的概念是批处理间隔、滑动间隔与窗口间隔。滑动间隔与窗口间隔必须是批处理间隔的整数倍。滑动间隔一般与批处理间隔设置相同，而窗口间隔要大一些。

处理的数据量由窗口间隔决定，而处理数据的间隔由滑动窗口决定。如果批处理间隔为 1，滑动窗口间隔为 2，窗口间隔为 4，则窗口之间会有重叠，批处理间隔的数据可能会被一个或者多个窗口间隔使用，因此数据在 Sparm Streaming 内不会被立即清除，但是 Sparm Streaming 进行了优化，重复数据不会重复处理。

在 Sparm Streaming 中会先设置号批处理间隔（batch duration），当超过批处理间隔的时候就会把采集到的数据汇总起来称为一批数据交给系统去处理。对于窗口操作而言，在其窗口内部会有 N 个批处理数据，批处理数据的大小由窗口间隔（window duration）决定，而窗口间隔指的就是窗口的持续时间，在窗口操作中，只有窗口的长度满足了才会触发批数据的处理。除了窗口的长度，窗口操作还有另一个重要的参数就是滑动间隔（slide duration），它指的是经过多长时间窗口滑动一次形成新的窗口，滑动窗口默认情况下和批次间隔的相同，而窗口间隔一般设置的要比它们两个大。在这里必须注意的一点是滑动间隔和窗口间隔的大小一定得设置为批处理间隔的整数倍。

在 Sparm Streaming 的执行过程中，会构建 DStream 链，最终转化为 Spark 作业提交并执行。

### 说一下 Sparm Streaming 如何处理反压？

Sparm Streaming 程序中当计算过程中出现 batch processing time > batch interval 的情况时，（其中 batch processing time 为实际计算一个批次花费时间，batch interval 为 Sparm Streaming 应用设置的批处理间隔），意味着处理数据的速度小于接收数据的速度，如果这种情况持续过长的时间，会造成数据在内存中堆积，导致 Receiver 所在 Executor 内存溢出等问题（如果设置 StorageLevel 包含 disk，则内存存放不下的数据会溢写至 disk，加大延迟），可以通过设置参数 spark.stream.receiver.maxRate 来限制 Receiver 的数据接收速率，此举虽然可以通过限制接收速率，来适配当前的处理能力，放置内存溢出，但也会引入其他问题。比如：producer 数据生产高于 maxRate，当前集群处理能力也高于 maxRate，则就会造成资源利用率下降等问题。为了更好地协调数据接收速率与资源处理能力，Sparm Streaming 从 v1.5 开始引入反压机制（back-pressure），通过动态控制数据接收速率来适配集群数据处理能力。

Sparm Streaming Backpressure：根据 JobScheduler 反馈作业的执行信息来动态调整 Receiver 数据接收速率。通过属性 "spark.stream.backpressure.enabled" 来控制是否启用 backpressure 机制，默认值 false，即不启用。

### 说一下 Sparm Streaming 支持的输入源有哪些？
* socketTextStream
* flumeStream
* kafkaStream
* fileStream
* networkStream

fileStream：监控一个 hdfs 目录，有新文件进入这个目录，获取这个文件的文件名，创建一个 DStream 即可。

### Sparm Streaming 优化？

运行时间优化：
1. 合理设置批处理时间
2. 减少数据序列化，反序列化的负担。DStream 同样也能通过 persist() 方法将数据流存放在内存中，默认的持久化方式是 MEMORY_ONLY_SER，也就是在内存中存放诗句同时序列化的方式
3. 减少因为任务提交和分发所带来的负担：akka 能够有效的确保任务及时分发，但是当批处理间隔非常小时，提交和分发任务的延迟会难以接受

内存使用优化：
1. 控制 batch size（批处理间隔内的数据量）。Sparm Streaming 会把批处理间隔内接收到的所有数据存放在 Spark 内部的可用内存区域中，因此必须确保当前节点 Spark 的可用内存中至少能容纳这个批处理时间间隔内的所有数据，否则必须增加新的资源以提高集群的处理能力
2. 及时清理不再使用的数据。前面讲到 Sparm Streaming 会将接收到的数据全部存储到内部可用内存区域中，因此对于处理过的不再需要的数据应及时清理，以确保 Sparm Streaming 有富余的可用内存空间。通过设置合理的 spark.cleaner.ttl 时长来及时清理超时的无用数据，这个参数需要小心设置以免后续操作中所需要的数据被超时错误处理。

### Sparm Streaming 优点、缺点？

优点：Sparm Streaming 会被转化为 Spark 作业执行，由于 Spark 作业依赖 DAGScheduler 和 RDD，所以是粗粒度方式而不是细粒度方式，可以快速处理小批量数据，获得准实时的特性；以 Spark 作业提交和执行，很方便地实现容错机制；DStream 是在 RDD 上的抽象，更容易与 RDD 进行互操作，需要将流式数据与批处理数据结合分析的情况下，非常方便。

缺点：不可避免的延迟

### Spark HashPartitioner 与 RangePartitioner 的实现？

HashPartitioner 分区的原理很简单，对于给定的 key，计算其 hashCode，并除以分区的个数取余，最后返回的值就是这个 key 所属的分区 ID。

从 HashPartitioner 分区的实现原理我们可以看出，其结果可能导致每个分区中数据量的不均匀，极端情况下会导致某些分区拥有 RDD 的全部数据，这显然不是我们需要的。而 RangePartitioner 分区则尽量保证每个分区中数据量的均匀，而且分区与分区之间是有序的，也就是说一个分区中的元素肯定都是比另一个分区内的元素小或者大；但是分区内的元素是不能保证顺序的。简单的说就是将一定范围内的数据映射到某一个分区内。

首先了解蓄水池抽样（Reservior Sampling），这是一个很有趣的问题，它能够在 O(n) 时间内对 n 个数据进行等概率随机抽取，例如：从 1000 个数据中等概率抽取 100 个。另外，如果数据集合的量特别大或者还在增长（相当于位置数据集合总量），该算法依然可以等概率抽样。

首先构建一个可放 k 个元素的蓄水池，将序列的前 k 个元素放入蓄水池中。然后从第 k + 1 个元素开始，以 k/n 的概率来替换掉蓄水池中的某个元素即可。当遍历完所有元素之后，就可以得到随机挑选出的 k 个元素。复杂度为 O(n)。

RangePartitioner 分区器的主要作用就是将一定范围内的数据映射到某一个分区内。该分区器的实现方式主要是通过两个步骤来实现的，第一步：先重整个 RDD 中抽取出样本数据，将样本数据排序，计算出每个分区的最大 key 值，形成一个 Array[key] 类型的数组变量 rangeBounds；第二部：判断 key 在 rangeBounds 中所处的范围，给出该 key 值在下一个 RDD 中的分区 id 下标，该分区器要求 RDD 中的 key 类型必须是可以排序的。

### Spark RDD 的内部数据结构及不足？

RDD 由以下几个部分组成：
* partitions：partition 集合，一个 RDD 中有多少 data partition
* dependencies：RDD 依赖关系，即对其他 RDD 的依赖列表
* compute(partition）：对于给定的数据集，需要做哪些计算，针对每个 partition 的计算函数，即对同一个 RDD 的每个切片的数据使用相同的计算函数
* preferredLocations：对于 data partition 的位置偏好

RDD 的不足：
1. 主要不支持细粒度的写操作
2. 不支持增量迭代计算（计算的时候只计算一部分数据）

### Spark join 的几种形式？

#### 1. Broadcast join

在数据库的常见模型中（比如星形模型或者雪花模型），表一般分为两种：事实表和维度表。维度表一般指固定的、变动较少的表，例如联系人、物品种类等，一般数据有限。而事实表一般记录流水，比如销售清单等，通常随着时间的增长不断膨胀。

因为 join 操作是对两个表中 key 值相同的记录进行拼接，在 SparkSQL 中，对两个表做 join 最直接的方式是先根据 key 分区，再在每个分区中把 key 值相同的记录拿出来做连接操作。但这样就不可避免地涉及到 shuffle，而 shuffle 在 Spark 中是比较耗时的操作，我们应该尽可能地设计 Spark 应用使其避免大量的 shuffle。

当维度表和事实表进行 join 操作时，为了避免 shuffle，我们可以将大小有限的维度表和全部数据分发到每个节点上，供事实表使用。executor 存储维度表的全部数据，一定程度上牺牲了空间，换取 shuffle 操作大量的耗时，这在 SparkSQL 中称作 Broadcast join。

看起来广播是一个比较理想的方案，但它有没有缺点呢？也是很明显的。这个方案只能用于广播较小的表，否则数据的冗余传输就远大于 shuffle 的开销；另外，广播时需要将被广播的表现 collect 到 driver 端，当频繁有广播出现时，对 driver 的内存也是一个考验。

#### 2. Shuffle Hash join

当一侧的表比较小时，我们选择将其广播出去以避免 shuffle，提高性能。但因为被广播的表首先被 collect 到 driver 端，然后被冗余分发到每个 executor 上，所以当表比较大时，采用 Broadcast join 会对 driver 端和 exector 端造成较大的压力。

但由于 Spark 是一个分布式的计算引擎，可以通过分区的形式将大批量的数据划分成 n 份较小的数据集进行并行计算。这种思想应用到 join 上便是 shuffle hash join 了。利用 key 相同必然分区相同的这个原理，SparkSQL 将较大表的 join 分而治之，先将表划分成 n 个分区，再对两个表中相应分区的数据分别进行 hash join。

Shuffle hash join 分为两个步骤：
* 对两张表分别按照 join keys 进行重分区，即 shuffle，目的是为了让有相同 join keys 值得记录分到对应的分区中。
* 对对应分区中的数据进行 join，此处先将小表分区构造为一张 hash 表，然后根据大表分区中记录的 join keys 值拿出来进行匹配。

#### 3. 大表与大表之间的 sort merge join

当两个表都非常大时，SparkSQL 采用了一种全新的方案来对表进行 join，即 sort merge join。这种实现方式不用讲一侧数据全部加载后再进行 hash join，但需要在 join 前将数据排序。

首先将两张表按照 join keys 进行了重新 shuffle，保证 join keys 值相同的记录会被分在相应的分区。分区后对每个分区内的数据进行排序，排序后再对相应的分区内的记录进行连接。

因为两个序列都是有序的，从头遍历，碰到 key 相同的就输出；如果不同，左边小就继续取左边，反之取右边。

可以看出，无论分区有多大，sort merge join 都不用把某一侧的数据全部加载到内存中，而是即用即取即丢，从而大大提升了大数据量下 sql join 的稳定性。

### Sparm Streaming 的容错处理？

RDD 的任一分区出现故障，都可以根据依赖的 RDD 恢复过来。由于 Sparm Streaming 中的所有数据的变换操作都是基于 RDD 的，因此只要输入数据集存在，所有的中间结果就可以计算出来。

1. 对于工作节点失效。针对不同的输入源有两种：
    1. 使用 HDFS 作为输入源：数据存储在 HDFS 上，所有数据都可以被重新计算，不会因为任何失败而丢失
    2. 使用基于网络接收数的数据源（kafka 等）：接收到的数据会在不同的节点上复制，当一个工作节点失效时，可以从另一份还存在的数据中重新计算，但是当接收数据的节点失效，一部分数据就有可能丢失，此时接收线程会在其他节点上启动继续接收数据。
2. 驱动节点失效。
* 主要利用 checkpoint 设置记录点实现驱动节点失效后的恢复。Sparm Streaming 周期性地将 DStream 的元信息写入 HDFS，一旦驱动节点失效，丢失的 StreamContext 可以从已经保存的记录点中恢复出来，并重新启动。

### Sparm Streaming 与 storm 的区别？

在 Storm 中，先要设计一个用于实时计算的图状结构，我们称之为拓扑（topology）。这个拓扑将会被提交给集群，由集群中的主控节点（master node）分发代码，将任务分配给工作节点（worker node）执行。一个拓扑中包括 spout 和 bolt 两种角色，其中 spout 发送消息，负责将数据流以 tuple 元组的形式发送出去；而 bolt 则将负责转换这些数据流，在 bolt 中可以完成计算、过滤等操作，bolt 自身也可以随机将数据发送给其他 bolt。由 spout 发送出的 tuple 是不可变数组，对应着固定的键值对。

1. 处理模型，延迟

虽然两个框架都具有可扩展性和容错特性，但它们的处理模型有着本质区别。Storm 会对每一次传入处理请求的事件做出响应，而 Sparm Streaming 会对较短时间内的所有请求批量提交来进行一次性处理。因此 Storm 在处理传入请求时延迟可缩短至次秒级，而 Sparm Streaming 可能需要几秒钟的延迟。

2. 容错，数据保证

二者在容错数据保证上做出了各自的权衡。Sparm Streaming 在容错方面提供了对状态计算的很好的支持。在 Storm 中，任一条单独的记录在经过系统时必须可以被追踪到，所以 Storm 仅保证所有记录都会至少处理一次，但是从错误中恢复过来时允许出现重复记录。这意味着可变状态可能被错误的更新两次。

Sparm Streaming 在另一方面，仅需要在处理级别时才进行操作追踪，因此可以有效地保证每个小批量请求（mini-batch）都会被精确处理一次，即便某个节点发生了故障。

3. 吞吐量：Sparm Streaming 大大提高了流式计算的吞吐量

### Spark 中  repartition 与 coalesce 的区别？

repartition 和 coalesce 它们两个都是对 RDD 的分区进行重新划分，repartition 只是 coalesce 接口中 shuffle 为 true 的简易实现。（假设 RDD 由 N 个分区，需要重新划分成 M 分区)

1. N 小于 M。

一般情况下 N 个分区有数据分布不均匀的状况，利用 HashPartitioner 函数将数据重新分区为 M 个，这时需要将 shuffle 设置成 true

2. N 大于 M 且和 M 相差不多。

假如 N 是 1000，M 是 100。那么就可以将 N 个分区中的若干个分区合并成一个新的分区，最终合并为 M 个分区，这时可以将 shuffle 设置为 false，在 shuffle 为 false 的情况下，如果 M > N 时，coalesce 为无效的，不进行 shuffle 过程，父 RDD 和子 RDD 之间是窄依赖关系。

3. N 大于 M 且和 M 相差悬殊。

这时如果将 shuffle 设置为 false，父子 RDD 是窄依赖关系，它们同处在一个 Stage 中，就可能造成 Spark 程序的并行度不够，从而影响性能，如果在 M 为 1 的时候，为了使 coalesce 之前的操作有更好的并行度，可以将 shuffle 设置为 true.

总之，如果 shuffle 为 false 时，如果传入的参数大于现有的分区数目，RDD 的分区数不变，也就是说不经过 shuffle，是无法将 RDD 的分区数变多的。

### 用 Scala 访问控制权限？

private、protected、public

和私有成员类似，Scala 的访问控制比 Java 来说也是稍显严格些。在 Scala 中，由 protected 定义的成员只能由定义该成员和其派生类型访问。而在 Java 中，由 protected 定义的成员可以由同一个包中的其它类型访问。在 Scala 中，可以通过其他方式来实现这个功能。

### Spark 中 persist 与 cache 的区别？

cache() 调用了 persist()。想要知道二者的不同，还需要看一下 persist() 函数：persist() 有一个 StorageLevel 类型的参数，这个表示的是 RDD 的缓存级别。

至此便可得出 cache() 与 persist() 的区别了：cache() 只有一个默认的缓存级别 MEMORY_ONLY，而 persist() 可以根据情况设置其它的缓存级别。

### 讲一下完整的 ETL 过程

ETL 是英文 Extract-Transform-Load 的缩写，用来描述将数据从来源端经过抽取（extract）、转换（transform）、加载（load）至目的端的过程。常见于数据仓库开发中将数据由业务系统归集到数据仓库（DW）或者数据集市的过程。在 ETL 三个部分中，花费时间最长的是“T”(Transform，清洗、转换)的部分，一般情况下这部分工作量是整个 ETL 的 2/3。

[ETL 详解](https://www.cnblogs.com/yjd_hycf_space/p/7772722.html)

### flume 如何采集数据？

Flume 的结构主要分为三部分：source、channel 以及 sink。其中 source 为源头，负责采集日志；channel 为通道，负责传输和暂时存储；sink 为目的地，将采集的日志保存起来。在真正日志采集过程中，根据待采集日志的类型以及存储需求，选择相应的类型的 source、channel 和 sink 进行配置，从而将日志采集并且保存起来。

### Tachyon ?

是一种内存文件系统，很好地解决各种作业之间的数据共享问题。利用堆外内存，避免了 GC 带来的延迟并解决进程间的数据共享。Spark 的 shuffle 从远端下载数据，将中间结果写入磁盘效率低下。