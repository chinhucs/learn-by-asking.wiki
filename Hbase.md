### 直接看知识点，未免感觉枯燥，通过提出一系列问题，然后去搜索、思考，然后得到解答，或许更有意思。

### 在 Hbase 中 master 的下线是否会引起 Hbase 完全宕机？

不会。因为 Hbase 的读请求不经过 hmaster，并且 region 的分裂由 regionserver 维护，因此当 hmaster 宕机之后，短暂时间内不会影响系统的读性能。

### 简述 Hbase

Hbase 为 Hadoop database，是一个基于行键（类似于 MySQL 中的主键）、面向列（当查询几个字段时可以大大减少读取的数据量）的非关系型数据库，列式存储可以解决数据的稀疏性，节省存储开销。底层依赖于 hdfs，使用 HDFS 作为底层存储系统。主要用于存储非结构化和半结构化数据，依赖于 HDFS，具有非常好的扩展性；Hbase 使用 LSM 树作为底层的存储结构，同时，提供了 WAL 与 replication 机制，具有很好的可靠性。Hbase 的核心功能模块有：client、zookeeper、regionserver、master.
* zookeeper：负责系统只有一个 master，存储 root 表的位置信息，存储所有 region 的寻址入口，负责监控 regionserver 的状态
* master：负责 region 分裂后新 region 的分配，负责当 regionserver 的负载均衡，负责管理用户对表的增删改查操作
* regionserver：负责用户的 IO 请求，负责 region 的分裂

regionserver：每个 regionsrver 由多个 hregion 组成，每个 hregion 对应着 table 中的一个 region，hregion 由一个或者多个 store 组成，每个 store 保存一个 columns family。每个 store 又由一个 memStore、一个 blockCache 和 0 至多个 storeFile 组成。storeFile 以 HFile 格式保存在 HDFS 上。用户的写请求首先写入 memStore，当 memStore 写满后会 flush 成一个 Hfile，当 HFile 的数量达到阈值后则会将 region 分裂成两个 region。在 compact 的时候，进行数据的更新和删除。因此 Hbase 只有增加数据，所有的删除和更新都是在 compact 的过程中完成，使得用户的写操作只要写入内存就可以，提高 Hbase 的 IO 性能。HFile 是面向列的，一个列族的数据放在多个 HFile 中。

blockCache 包含三个级别的优先级队列：single、multi、in memory
* single：如果一个 block 被第一次访问，则放在这一级队列中
* multi：如果一个 block 被多次访问，则从 single 队列移动到 multi 队列
* in memory：它是静态的（在 column family 上设置），不会像其他两种 cache 会因为访问频率而发生改变，这就决定了它的独立性，另外两种 block 访问次数再多也不会被放到 in memory 的区段里去，in memory 的 block 不管是第几次访问，总是被放置到 in memory 的区段中

blockCache 实现的机制是分级缓存，避免缓存之间的相互影响。淘汰策略采用 LRU 算法。首先淘汰 single，其次 multi，最后是 in memory。

每一个 regionserver 有一个 Hlog 对象，用户写入 memStore 的同时，会先写入 HLog，避免当 regionserver 发生故障时 memStore 中未 flush 的数据丢失。

一部分作为 memStore，主要用来写；另外一部分作为 blockCache，主要用于读

读请求先到 memStore 中查数据，查不到就到 blockCache 中查，再查不到就会到磁盘上读，并把读的结果放入 blockCache。由于 blockCache 采用的是 LRU 策略，因此 blockCache 达到上限（heapSize * hfile.block.cache.size * 0.85）之后，会启动淘汰机制，淘汰掉最老的一批数据。一个 regionserver 上有一个 blockCache 和 N 个 memStore。

### Hbase 中 master 进行负载均衡的算法？

全局、随机、批量启动

### 简述 Hbase 的特点

1. Hbase 是一个分布式的基于列式存储的数据库，基于 Hadoop 的 hdfs 存储，zookeeper 进行管理
2. Hbase 适合存储半结构化或非结构化数据，对于数据结构字段不够确定或者杂乱无章很难按一个概念去抽取的数据
3. Hbase 为 null 的记录不会被存储
4. 基于的表包含 rowkey，时间戳，列族。新写入数据时，时间戳更新，同时可以查询到以前的版本
5. Hbase 是主从架构。Hmaster 作为主节点，HregionServer 作为从节点

### Hbase 表中新建列对行键有什么影响？

1. 增加行键的冗余
2. Hbase 的 flush 与 compact 时以 region 为单位

### 在 Hbase 中 regionserver 发生故障后的处理过程？

每个 regionserver 都有一个 HLog 对象，每次用户的请求写入 memStore 之前会先写入 HLog 对象，当 HLog 对象写满会被 flush 到磁盘。当 regionserver 发生故障时，zookeeper 不能通过心跳与 regionserver 保持通信，则会删除 regionserver 节点。Master 通过 watcher 感知到之后，首先会处理 HLog，将其中的不同 region 的 log 拆分到不同的 region 目录中，然后将 region 重新分配，分配这些 region 的 regionserver 机器，在加载 region 的过程中发现有 HLog，先将 HLog 中的数据放入 memStore，然后再 flush 到 HFile，完成数据的恢复。

Hregion 迁移是要下线，会暂时不可用，但是速度快，不会对数据的读写造成影响。

### Hbase region 切分过程？

需根据 Hbase 的目录结构来分析，该过程完成迅速，只是在为 region 创建两个引用文件，每个持有原 region 的一半。
1. 首先 regionserver 在父 region 下创建切分目录，当创建成功后会关闭该 region
2. 在切分目录下创建相应的文件结构：两个子 region 目录以及引用文件，每个引用文件指向原始 region 的一半记录。若此过程成功，则将两个子 region 目录移动至表目录下。同时 meta 表进行更新，表示父 region 已经被切分，避免再被错误打开
3. 开启多个线程异步将原始 region 的数据真正地写成两半，取代引用文件，发生在子 region 的 temp 目录下。一旦文件生成，则替代引用文件。
4. 当切分完成后，原 region 被删除。Master 收到这次切分的通知后根据 regionserver 的负载情况选择是否进行 region 迁移

### Hbase 合并过程？

memStore 的 flush 操作会逐渐增加磁盘上的文件目录数，当文件数量达到一定程度后，会将这些文件合并成规模更少但更大的文件。当最大的文件超过了设置的阈值后，会进行 region 切分。

包括两种合并：大合并与小合并

小合并：将一些小文件合并成更大的文件。合并文件的数量可以通过配置文件设置。也可以设置合并的文件的最大 size，超过该 size 的会被 compaction 排除在外。

大合并：会将所有的文件合并成一个。

### 介绍 Hbase 过滤器

Hbase 通过过滤器减少网络传输的数据，过滤器在 regionserver 发生作用，数据仍然需要从磁盘读入 regionserver，因为 Hbase 表里存储大量的数据，网络 IO 的节省更有意义。如果先读出所有数据传到客户端再过滤出有用数据，开销很大。主要包括六种：
* 比较器：比较器包括多种，一般与其他过滤器结合使用，比如列值过滤器 singleColumnValueFilter，常用的包括：
    * BinaryComparator：按照字典序比较 byte 数据值
    * BinaryPrefixComparator：前缀比较器，只是比较左端的数据是否相同，即前缀是否相同
    * RegexStringComparator：提供一个正则的比较器，仅支持 EQUAL 和 非 EQUAL
    * SubstringComparator：判断提供的子串是否出现在 value 中
* 列值过滤器：singleColumnValueFilter 用于测试列值相等、不等、范围等情况。比如检查列值和 "myValue" 相等的查询
* 键值元数据过滤器：与比较器配合使用，评估一行的键是否存在
    * FamilyFilter：用于过滤列族，一般在 scan 过程中设置某些列族来实现，并不直接使用该过滤器
    * QualifierFilter：用于列名过滤
    * ColumnPrefiFilter：用于列名前缀过滤
* 行键过滤器：RowFilter 是用来对 rowkey 进行过滤的
* 功能过滤器：
    * PageFilter：按行分页
    * KeyOnlyFilter：只返回每行的行键，值全部为空
    * FirstKeyOnlyFilter：如果你只想返回的结果集中只包含第一列的数据，那么这个过滤器能够满足你的要求。它在找到每行的第一列之后就会停止扫描，从而使扫描的性能也得到了一定的提升
* 布隆过滤器

### 介绍 Hbase 计数器

分为单列计数器与多列计数器，本质上计数器是列，有自己的列族和列名。可以方便快速地进行计数操作。其增量可以是正是负。

### Hbase 协处理器（coprocessor）

思想：把处理的复杂的代码分发到各个 regionserver，使大部分的计算可以在服务器端，或者扫描的时候完成，提高效率。比如对于一些聚合操作，如果将计算推送到服务器端，服务器直接操作数据，避免通信开销，可以提高扫描器的效率。协处理器有两种：observer 与 endpoint。每种协处理器都有一个优先级：system/user，system 的优先级永远高于 user。优先级决定处理器的执行顺序：每个协处理器都有自己的处理环境。协处理器可以被全局加载，作用在所有表和 region 上，是系统级协处理器；或者是管理员能指定协处理器工作在一个表的所有 region 上，是基于表的，表级协处理器。

协处理器有两种：一种是 observer，即观察者，类似于触发器，支持插入用户代码，重写向上调用方法，类似于传统数据库的触发器。为了理解 observer 协处理器，先来理解一个请求的生命周期是有帮助的。一个请求从客户端开始，创建一个请求对象，在 HTableInterface 实现上调用合适的方法。例如，创建一个 Put 实例，调用 put() 方法。HBase 客户端基于行键定位到应该接收该 Put 的 regionserver，发起 RPC 调用。RegionServer 收到 Put，把它转交给合适的 region。该 Region 处理该请求，然后构造一个返回给客户端的回应。Observer 位于客户端和 HBase 之间，在这个过程发生时修改数据访问。你可以在每个 get 命令后运行一个 observer，修改返回给客户端的结果，或者你可以在一个 put 命令后运行一个 observer，在客户端写入 HBase 的数据存入硬盘之前执行操作。多个 observer 可以同时被登记，它们按照优先级次序被执行。CoprocessorHost 类代表 region 管理 observer 的登记和执行。支持多种回调：preopen(), postopen(), preget(), preput(), postput() 等。

另一种是 endpoint，即端点，类似于存储过程，终端是动态 RPC 插件的接口，它的实现代码被安装在服务器端，从而能够通过 HBase RPC 唤醒。客户端可以在任意时候调用一个终端，它们的实现代码会被目标 region 远程执行，结果会返回到客户端，这个过程类似于轻量级 mapreduce 任务：map 是 endpoint 的执行端，在 regionserver 的每个目标 region 上执行，reduce 是最终的聚合。Endpoint 扫描 region 中指定的列，并聚合这些值，并返回给客户端，客户端收集这些部分聚合的结果并返回给远端的 endpoint 调用，将这些结果相加，得到基于全表的最终结果。

协处理器提供了一些新特征：二级索引，复杂过滤器和权限控制。