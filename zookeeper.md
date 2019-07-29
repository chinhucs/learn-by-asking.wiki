### 直接看知识点，未免感觉枯燥，通过提出一系列问题，然后去搜索、思考，然后得到解答，或许更有意思。

### 简述 ZAB 协议以及 zookeeper

ZAB 协议：ZAB 是为 zookeeper 设计的原子广播协议，借鉴 Paxos 算法，是一种分布式一致性算法，保证 zookeeper 集群中数据最终一致性。ZAB 协议只允许有一个主进程接受客户事务请求并处理，即 leader。当 leader 收到请求后，将事务请求转化成事务 proposal，由于 leader 为每一个 follower 创建一个队列，并把该事务放入响应队列中，保证事务的顺序性。之后在队列中顺序地向 follower 广播该提案。follower 接收到提案后，以事务的形式写入本地日志中，并向 leader 发送 ack。leader 会等待其他 follower 的回复，当超过半数的 follower 向 leader 发送回复，leader 会向其他节点发送 commit 消息，同时 leader 提交该事务。

ZAB 有两种模式：故障恢复模式以及消息广播模式。

当系统启动或者 leader 服务器出现故障等现象时，进入故障恢复模式。将会开启新的一轮选举，选举产生的 leader 会与过半的 follower 进行数据同步，使数据一致。当同步结束后，退出故障恢复模式，进入消息广播模式。当一台遵从 ZAB 协议的机器启动后，如果检测到有 leader 在广播消息，会自动进入故障恢复模式，当其完成与 leader 的同步以后，进入消息广播模式。如果集群中的非 leader 节点接收到客户端请求，非 leader 节点会先将请求发送到 leader 服务器。

故障恢复如下：
1. 保证已经在 leader 机器上提交的事务最终被所有机器提交
2. 丢弃只在 leader 机器上被提出的事务

为保证以上两点：
* Leader选举：选择 ZXID 最大的节点作为 Leader。
* 数据同步：leader 为每个 follower 创建一个队列，将没有被各个 follower 提交的事务 proposal 填入各个队列，并分发给 follower。follower 事务同步以后，leader 会将它加入到真正可用 follower 列表中。

Leader 重新选举条件：
1. leader 宕机或发生故障
2. 集群中少于一半的节点与当前 leader 保持连接

zookeeper:
* zookeeper 为分布式应用提供了一个高效可靠的分布式协调服务；
* 实现依赖于 ZAB 协议，实现了一种主备模式的架构来保持集群的数据一致性；
* zookeeper 可以帮助分布式应用以一个共享的树形的命名空间实现协调；
* zookeeper 将数据全部存储在内存中并且集群中任意一台机器都可以响应客户端读操作，因此它更适合用以读操作为主的场景；zookeeper 集群节点有三种角色：leader、follower、observer。
    * leader：通过选举产生的集群领导者；提供读写服务；
    * follower：提供读服务；参与 leader 选举和写操作“过半写成功”策略；
    * observer：提供读服务；不参与选举，也不参与过半写成功策略，不影响集群写性能的前提下提升集群的读性能；
* zookeeper 集群节点总数为奇数；
* zookeeper 数据节点类型：持久节点（只能采用删除操作清除该节点）、临时节点（其生命周期取决于session 是否失效）、顺序节点（子节点顺序表，节点名有数字后缀）；
* zookeeper 每个节点都有 Stat 结构（数据节点的所有状态信息）
* 最重要的功能：watcher；
* 开源客户端：zkclient、curator； 




