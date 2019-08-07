### 直接看知识点，未免感觉枯燥，通过提出一系列问题，然后去搜索、思考，然后得到解答，或许更有意思。

### 分布式的情况下，如何保证消息的顺序？

在特定的业务场景中我们可能需要保证消息消费的顺序性，因此需要消息中间件来提供消息顺序性的保证，通常 MQ 可以保证先到队列的消息按照顺序分发给消费者来保证顺序。

以 Kafka 为例
![kafka拓扑结构](https://github.com/chinhucs/learn-by-asking/blob/master/img/kafka-structure.png)

Kafka 的整体架构非常简单，是显式分布式架构，是一个分布式的、可分区的、可复制的消息系统，producer、broker 和 consumer 都可以有多个。producer、consumer 实现 Kafka 注册的接口，数据从 producer 发送到 broker，broker 承担一个中间缓存和分发的作用。broker 分发注册到系统中的 consumer。broker 的作用类似于缓存，即活跃的数据和离线处理系统之间的缓存。客户端和服务器端的通信，是基于简单，高性能，且与编程语言无关的 TCP 协议。几个基本概念：
* Topic：特指 Kafka 处理的消息源（feeds of messages）的不同分类
* Partition：Topic 物理上的分组，一个 topic 可以分为多个 partition，每个 partition 是一个有序的队列。partition 中的每条消息都会被分配一个有序的 id（offset）
* Message：消息，是通信的基本单位，每个 producer 可以向一个 topic（主题）发布一些消息
* Producers：消息和数据生产者，向 Kafaka 的一个 topic 发布消息的过程叫做 producers
* Consumers：消息和数据消费者，订阅 topics 并处理其发布的消息的过程叫做 consumers
* Broker：缓存代理，Kafka 集群中的一台或多台服务器统称为 broker
![kafka消息发送的流程](https://github.com/chinhucs/learn-by-asking/blob/master/img/kafka-working-process.png）
一个 topic 是对一组消息的归纳。对每个 topic，kafka 对它的日志进行了分区，如下图：
![kafka分区示意图](https://github.com/chinhucs/learn-by-asking/blob/master/img/kafka-topic-partition.png)
partition 是以文件的形式存储在文件系统中。比如，创建了一个名为 page_visits 的 topic，其有 5 个 partition，那么在 Kafka 的数据目录中（由配置文件中的 log.dirs 指定的）中就有这样 5 个目录：page-visits-0, page-visits-1, page-visits-2, page-visits-3, page-visits-4, 其中命名规则为 <topic_name>-<partition_id>，里面存储的分别就是这 5 个 partition 的数据

partition 中的每条 message 由 offset 来表示它在这个 partition 中的偏移量，这个 offset 不是该 message 在 partition 数据文件中的实际存储位置，而是逻辑上的一个值，它唯一确定了 partition 中的每一条 message。因此，可以认为 offset 是 partition 中 message 的 id。partition 中的每条 message 包含了以下三个属性：offset、messageSize、data

新数据是添加在文件末尾（调用 FileMessageSet 的 append 方法），不论文件数据文件有多大，这个操作永远都是 O(1)。查找某个 offset 的 message（调用 FileMessageSet 的 searchFor 方法）是顺序查找的，因此，如果数据文件很大的话，查找的效率就低。

那 Kafka 是如何解决查找效率的问题呢？有两大法宝：分段；索引
1. 数据文件的分段。Kafka 解决查询效率的手段之一是将数据文件分段，比如有 100 条 Message，它们的 offset 是从 0 到 99。假设将数据文件分成 5 段，第一段为 0-19，第二段为 20-39，以此类推，每段放在一个单独的数据文件里面，数据文件以该段中最小的 offset 命名。这样在查找指定 offset 的 message 的时候，用二分查找就可以定位到该 message 在哪个段中。
2. 为数据文件建索引。数据文件分段使得可以在一个较小的数据文件中查找对应的 offset 的 message 了，但这依然需要顺序扫描才能找到对应 offset 的 message。为了进一步提高查找的效率，Kafka 为每个分段后的数据文件建立了索引文件，文件名与数据文件的名字是一样的，只是文件的扩展名为 .index

每个分区都由一系列有序的、不可变的消息组成，这些消息被连续的追加到分区中。分区中的每个消息都有在一个可配置的时间段内，Kafka 集群保留所有发布的消息，不管这些消息有没有被消费。比如，如果消息的保存策略被设置为 2 天，那么在一个消息被发布的两天时间内，它都是可以被消费的。之后它将被丢弃以释放空间。Kafka 的性能是和数据量无关的常量级的，所以保留太多的数据并不是问题。

实际上每个 consumer 唯一需要维护的数据是消息在日志中的位置，也就是 offset。这个 offset 有 consumer 来维护：一般情况下随着 consumer 不断地读取消息，这 offset 的值不断增加，但其实 consumer 可以以任意的顺序读取消息，比如它可以将 offset 设置成一个旧的值来重新读之前的消息。一个连续的序列号叫做 offset，用来在分区中唯一地标识这个消息。

相比较传统地消息系统，Kafka 可以很好地保证有序性。传统的队列在服务器上保存有序的消息，如果多个 consumer 同时从这个服务器消费消息，服务器就会以消息存储的顺序向 consumer 分发消息。虽然服务器按顺序发布消息，但是消息是被异步的分发到各 consumer 上，所以当消息到达时可能已经失去了原来的顺序，这意味着并发消费将导致顺序错乱。为了避免故障，这样的消息系统通常使用“专用 consumer”的概念，其实就是只允许一个消费者消费消息，当然这就意味着失去了并发性。

这方面 Kafka 做的更好，通过分区的概念，Kafka 可以在多个 consumer 组并发的情况下提供较好的有序性和负载均衡。将每个分区只分发给一个 consumer 组，这样一个分区就只被这个组的一个 consumer 消费，就可以顺序的消费这个分区的消息。因为有多个分区，依然可以在多个 consumer 组之间进行负载均衡。注意 consumer 组的数量不能多于分区的数量，也就是说有多少分区就允许多少并发消费。

由于分区的消费互不干扰，因此 Kafka 也只能保证分区上的强顺序性，当需要 topic 级别的强顺序性时，可以通过只创建一个分区的 topic 来实现。Kafka 只能保证一个分区之间消息的有序性，在不同的分区之间是不可以的，这已经可以满足大部分应用的需求。如果需要 topic 中所有消息的有序性，那就只能让这个 topic 只有一个分区，当然也就只有一个 consumer 组消费它。

### Kafka 消息的持久化和顺序读写？

Kafka 没有使用内存作为缓存，而是将数据持久化到磁盘，因此 Kafka 中被消费的消息也不会立即删除。同时 Kafka 的每个队列（即每个 topic 可以包含多个分区并持久化到不同的文件中）可以实现顺序读写。先进入的会先读，按照写的顺序来读，这个以此可以读很多，因为只需要一个偏移量和起始位置两个参数就可以控制读了。

### Kafka的使用场景

1. 日志收集：一个公司可以用Kafka可以收集各种服务的log，通过kafka以统一接口服务的方式开放给各种consumer，例如hadoop、Hbase、Solr等。
2. 消息系统：解耦和生产者和消费者、缓存消息等。
3. 用户活动跟踪：Kafka经常被用来记录web用户或者app用户的各种活动，如浏览网页、搜索、点击等活动，这些活动信息被各个服务器发布到kafka的topic中，然后订阅者通过订阅这些topic来做实时的监控分析，或者装载到hadoop、数据仓库中做离线分析和挖掘。
4. 运营指标：Kafka也经常用来记录运营监控数据。包括收集各种分布式应用的数据，生产各种操作的集中反馈，比如报警和报告。
5. 流式处理：比如spark streaming和storm
6. 事件源

### Kafka 的零拷贝？

在 Kafka 中，使用 sendfile 调用减少了数据从磁盘读取到发送的之间的内核态到用户态之间的状态转换。

### Kafka 与传统消息队列的区别？

首先 Kafka 会将接收到的消息分区（partition），每个主题（topic）的消息有不同的分区。这样一方面消息的存储就不会受到单一服务器存储空间大小的限制，另一方面消息的处理也可以在多个服务器上并行。

其次为了保证高可用，每个分区都会有一定数量的副本（replica）。这样如果有部分服务器不可用，副本所在的服务器就会接替上来，保证应用的持续性。

Kafka 还具有 consumer group 的概念，每个分区只能被同一个 group 的一个 consumer 消费，但可以被多个 group 消费。