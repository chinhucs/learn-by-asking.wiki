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