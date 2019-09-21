### 直接看知识点，未免感觉枯燥，通过提出一系列问题，然后去搜索、思考，然后得到解答，或许更有意思。

有几篇关于 zookeeper 的文章不错，放一下原作者的文章链接：
1. [Zookeeper系列（1）--分布式一致性理论，CAP，BASE理论](https://blog.csdn.net/u013679744/article/details/78674779)
2. [Zookeeper系列（2）--2PC、3PC及其应用](https://blog.csdn.net/u013679744/article/details/79188945)
3. [Zookeeper系列（3）--Paxos算法的原理及过程透彻理解](https://blog.csdn.net/u013679744/article/details/79222103)
4. [Zookeeper系列（4）--ZK概述，数据模型，节点特性，Watcher机制、ACL及数据存储](https://blog.csdn.net/u013679744/article/details/79230418)
5. [Zookeeper系列（5）--ZAB协议，消息广播，崩溃恢复，数据同步](https://blog.csdn.net/u013679744/article/details/79240249)
6. [Zookeeper系列（6）-- Zookeeper的典型应用场景](https://blog.csdn.net/u013679744/article/details/79371022)

### 简述 ZAB 协议以及 zookeeper

ZAB 协议：ZAB（Zookeeper Atomic Broadcast） 是为 zookeeper 设计的原子广播协议，借鉴 Paxos 算法，是一种分布式一致性算法，保证 zookeeper 集群中数据最终一致性。ZAB 协议只允许有一个主进程接受客户事务请求并处理，即 leader。当 leader 收到请求后，将事务请求转化成事务 proposal，由于 leader 为每一个 follower 创建一个队列，并把该事务放入响应队列中，保证事务的顺序性。之后在队列中顺序地向 follower 广播该提案。follower 接收到提案后，以事务的形式写入本地日志中，并向 leader 发送 ack。leader 会等待其他 follower 的回复，当超过半数的 follower 向 leader 发送回复，leader 会向其他节点发送 commit 消息，同时 leader 提交该提案。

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

##### zookeeper 的应用

1. 负载均衡：即可以通过 zookeeper 作为元数据存储 ip，方便 ip 修改，也可以利用 zk 做协调者，协调个节点
2. 获得全局唯一命名：利用 zk 作为协调者，通过顺序节点的特性，得到唯一的命名，可以作为一个主键生成的方法
3. master 选举：利用 zk 作为协调者，并发对一个节点的创建只有一个会成功，那么这个节点的反复创建删除，就成了 master 选举的过程
4. 分布式队列：利用 zk 协调者的角色，借助顺序节点实现的队列
5. 分布式读写锁：利用 zk 作为协调者，借助顺序节点，将多个读写请求排队，后面节点监听前面节点的删除事件来实现进入临界区的操作。其中读节点需要监听它前面的写节点，写节点需要监听它前一个节点。

### 简述你所知道的分布式一致性协议

2pc（二阶段提交协议）, 3pc（三阶段提交协议）, paxos, zab

在分布式应用中，每个节点都知道自己的事务提交的结果是成功或者失败，但是无法直接获取其他分布式节点的结果。因此，需要一个协调者，其他节点成为参与者。

#### 2pc（二阶段提交协议）

提交事务请求 -> 执行事务提交；缺点：同步阻塞（参与者之间阻塞）、单点问题，脑裂（导致数据不一致问题）。主要用于关系型数据库中，解决了分布式事务的原子性问题。

1. 提交事务请求
* 首先向其他节点询问是否可以执行事务提交操作，并发送事务给各个节点
* 然后各个节点执行事务，并将操作写入本地事务日志
* 各个参与者向协调者发送反馈
2. 执行事务提交
    1. 若协调者收到了所有参与者的 ACK 反馈：
        * 向所有参与者发送 commit 消息
        * 参与者收到 commit 消息后，执行事务操作并向协调者发送 ACK 反馈，然后释放事务资源
        * 协调者收到反馈后完成事务
    2. 若协调者收到了一个参与者的 NO 反馈，或者协调者等待超时之后：
        * 向所有参与者节点发送回滚请求
        * 参与者收到后执行回滚请求
        * 执行完后向协调者发送 ACK 反馈
        * 协调者接收到所有参与者的 ACK 反馈后完成事务中断

#### 3pc（三阶段提交协议）

cancommit -> precommit -> docommit；缺点：单点故障，数据不一致性问题（若出现网络分区）；优点：解决了同步阻塞问题（超时提交策略，第三阶段参与者等待超时后会提交事务），因为 precommit 解决了同步阻塞的问题。

1. cancommit：协调者向参与者发送包含事务内容在内的 cancommit 请求，并等待参与者反馈。
    * 参与者接收到 cancommit 请求之后，若判断自己可以顺利执行事务，则向协调者发送 ACK 响应，否则返回 NO；
2. precommit
    * 若协调者收到了所有参与者的 ACK 反馈，则向所有参与者发送 precommit 请求，等待反馈。参与者收到后执行事务，并将操作写入本地事务日志，向协调者发送反馈；
    * 若参与者在第一阶段的反馈中存在 NO 或者协调者等待超时，则向所有的参与者发送中断请求
3. docommit
    * 如果协调者收到了第二阶段的所有参与者的 ACK 请求，则向参与者发送 docommit 请求，执行事务的提交。参与者收到 docommit 请求后执行事务的提交，成功后释放事务资源。参与者事务提交后向协调者发送 ACK 反馈，协调者收到所有参与者反馈后，完成事务的提交
    * 若协调者等待超时，或者第二阶段中有参与者发送 NO 反馈，向所有参与者发送中断请求。参与者收到后执行事务回滚，回滚结束后释放事务资源，向协调者发送 ACK 响应，协调者收到所有的 ACK 响应后中断事务。

#### paxos 算法

Paxos 算法是一种基于消息传递的且具有高度容错性的一种算法，解决的问题是一个分布式系统如何就某个值（决议）达成一致。该算法前提是不存在拜占庭将军问题。在该算法中一种有三种角色：proposer、acceptor、learner。proposer 负责提出提案，acceptor 负责对提案裁决，leaner 负责学习得到的提案。为了避免单点故障，会有一个 acceptor 集合，proposer 向该集合发送提案，acceptor 集合中的每个成员都有可能同意该提案并且每个 acceptor 只能批准一个提案，当有一半以上的成员同意，则同意该提案。

主要过程如下：两个部分 prepare 阶段、accept 阶段

##### prepare 阶段：

Proposer 提出编号为 N 的提案，然后向 Acceptor 集合发送 Prepare 请求。Acceptor 做出反馈：保证不会再接受编号比 N 小的提案（优化：忽略编号小于已经批准的提案的请求）；如果 Acceptor 已经批准过某提案，会向 proposer 返回已经批准的编号最大的提案的 value 值。

如果 proposer 收到了集合至少一半的响应，则会发送一个针对 [N, V] 的 accept 请求给 Acceptor。V 为收到的所有响应中编号最大的提案的值。如果响应不包括值，则可以由 proposer 任意选择值。

##### accept 阶段：

Acceptor 收到 accept 请求后，只要未收到任何编号大于 N 的 prepare 请求，则通过该提案（accept 阶段接受提案的要求）。

learner 学习策略三种：
![learner三种学习策略](https://github.com/chinhucs/learn-by-asking/blob/master/img/three-method-paxos-learner.png)

优化：为了避免死循环，比如两个 proposer 一次提出一系列编号递增的提案。可以产生一个主 proposer，提案只能由主 proposer 负责提出。

关于 paxos 算法的应用：chubby（分布式锁服务、GFS 中的 master 选举）

### 简述 ZAB 集群数据同步的过程

ZooKeeper 中的事务都是有一个全局唯一的 ID 成为 zxid，zxid 由两部分组成：一部分为 leader 周期 epoch，另一部分为递增计数器。从算法的角度描述数据同步的过程：

#### 第一阶段（准 leader 生成初始化事务集合）
1. 对于准 leader，集群中的所有 followe r向准 leader 发送一个自己最后接受的事务的 epoch 值
2. 然后当准 leader 收到集群中过半的 follower 发送的 epoch 值之后，在其中选出最大的 epoch 值，这边可以称为 e 值，并加 1 得到 e1，并将这个 e1 发送到集群中过半的 follower。
3. 当 follower 收到准 leader 发送的 epoch 值后，与自己的 epoch 值比较。若小于，则将自己的 epoch 值更新为 e1，并向准 leader 发送ACK 消息，包括 epoch 值和历史事务集合。
4. 当准 leader 收到 ACK 信息后会在所有的历史事务集合中选择其中的一个历史事务集合作为初始化事务集合，该历史事务集合满足其 zxid 最大。

#### 第二阶段（数据同步）
1. 然后就开始正式同步了，准 leader 会将 epoch 值与初始化事务集合发给集群中过半的 follower。leader 会为每一个 follower 分配一个队列，并将那些没有被各个 follower 同步的事务以 proposal 的形式发给各个 follower，并在后面追加 commit 消息，表示该事务已经被提交。
2. 当 follower 收到后，会接受初始化事务集合里的事务，并执行，随后反馈给准 leader 表明自己已处理
3. 准 leader 收到后给 follower 发送 commit 消息，follower 收到 commit 后提交事务，完成数据同步。

注：在 ZooKeeper 选举中，通过投票（内部投票与外部投票）。同步过程与上相似，但是会简单一些，因为选举得到的 leader 就是 zxid 最大的机器。若 zxid 一致则选取的是 myid 最大的机器。

### 简述 zookeeper 中的 ACL

ACL 全称 Access Control，在分布式系统中非常重要。ZooKeeper 中的 ACL 由三部分组成：权限模式（Scheme）、授权对象（ID）、权限（Permission）。

传统的文件系统中，ACL 分为两个维度，一个是属组，一个是权限，子目录/文件默认继承父目录的 ACL。而在 ZooKeeper 中，node 的 ACL 是没有继承关系的，是独立控制的。ZooKeeper 的 ACL，可以从三个维度来理解：一是 scheme; 二是 id; 三是 permission，通常表示为scheme:id:permissions, 下面从这三个方面分别来介绍：

1. scheme：scheme 对应于采用哪种方案来进行权限管理，zookeeper 实现了一个 pluggable 的 ACL 方案，可以通过扩展 scheme，来扩展 ACL 的机制。zookeeper-3.4.4 缺省支持下面几种 scheme：
* world：它下面只有一个 id，叫 anyone, world:anyone 代表任何人，zookeeper 中对所有人有权限的节点就是属于 world:anyone 的
* auth：它不需要 id，只要是通过 authentication 的 user 都有权限（zookeeper 支持通过 kerberos 来进行 authencation，也支持 username/password 形式的 authentication）
* digest：它对应的 id 为 username:BASE64（SHA1(password))，它需要先通过 username:password 形式的 authentication
* ip：它对应的 id 为客户机的 ip 地址，设置的时候可以设置一个 ip 段，比如 ip:192.168.1.0/16，表示匹配前 16 个 bit 的 ip 段
* super：在这种 scheme 情况下，对应的 id 拥有超级权限，可以做任何事（cdrwa）
2. id：id 与 scheme 是紧密相关的
3. permission：zookeeper 目前支持下面一些权限：
* CREATE(c)：创建权限，可以在当前 node 下创建 child node
* DELETE(d)：删除权限，可以删除当前的 node
* READ(r)：读权限，可以获取当前 node 的数据，可以 list 当前 node 所有的 child nodes
* WRITE(w)：写权限，可以向当前 node 写数据
* ADMIN(a)：管理权限，可以设置当前 node 的 permission

如前所述，在 zookeeper 中提供了一种 pluggable 的 ACL 机制。具体来说，就是每种 scheme 对应于一种 ACL 机制，可以通过扩展 scheme 来扩展 ACL 的机制。在具体的实现中，每种 scheme 对应一种 AuthenticationProvider。每种 AuthenticationProvider 实现了当前机制下 authentication 的检查，通过了 authentication 的检查，然后再进行统一的 permission 检查，如此便实现了 ACL。所有的 AuthenticationProvider 都注册在 ProviderRegistry 中，新扩展的 AuthenticationProvider 可以通过配置注册到 ProviderRegistry 中去。

### zookeeper 底层实现数据一致性

主要通过事务日志以及数据快照来实现的。

事务日志记录了对 zookeeper 的操作，以 zxid 命名，可以快速地定位到查询的事务。它还采用了磁盘预分配策略，未使用的部分写为 0，避免每次追加数据都需要磁盘 IO 为文件开辟新空间。其每个日志文件大小固定为 64M。

数据快照：是 zookeeper 数据存储的另一个非常重要的机制。用来记录某一时刻 zookeeper 全部内存数据内容，将其写入到指定的磁盘文件中，也是使用 zxid 作为文件后缀名，但是它没有采用磁盘预分配的策略。因此数据快照文件在一定程度上反映了当前 zookeeper 的全量数据大小。

对于每一次的客户端操作都写入日志文件，同时更新 zookeeper 的内存数据。当 zookeeper 进行了若干次（snapCount）操作之后，会将内存中的全量数据 dump 到本地文件，即数据快照。

为了避免 zookeeper 中所有节点同时进行数据快照，zookeeper 采用过半随机的策略。开始快照时，首先关闭当前日志文件。重新创建一个新的日志文件。从内存中获取 zookeeper 的全量数据和校验数据，并序列化写入到本地磁盘文件，以本次写入的第一个事务的 zxid 为后缀。

数据恢复时会加载最近 100 个快照文件。之所以是 100 个是可能最近的那个快照文件不能通过校验。则向前继续解析，直到第一个可以正确校验的快照文件截止。然后执行事务日志中的操作，此时即使不是最近一个快照文件，我们可以从快照文件中找到 zxid，便可以定位到具体事务文件从哪一个开始。

### 简述 zookeeper 部署的时候以多少个实例部署，为什么？

2N + 1，最少三个
1. zookeeper 集群的写操作，由 leader 节点负责，它会通知所有节点进行写入操作，只有收到半数以上节点的成功反馈，才算成功。如果是部署 2 个节点的话，那就必须都成功。
2. zookeeper 的选举策略也是需要半数以上的节点同意才能当选 leader，如果是偶数节点可能导致票数相同的情况
3. 只有当半数以上的节点存活时，zookeeper 集群才能对外服务，维持正常状态，如果是 2 个节点，只要其中一个挂掉，那么剩下的 1 个并不能满足半数以上的规则。

### zk 的某个机器挂了，整个集群如何处理？

根据挂掉的是 leader 还是 follower 进行不同的处理。

zookeeper 本身是集群，推荐配置不少于 3 个服务器。zookeeper 自身也要保证当一个节点宕机时，其他节点会继续提供服务。如果是一个 follower 宕机，还有 2 台服务器提供访问，因为 zookeeper 上的数据是有多个副本的，数据并不会丢失；如果是一个 leader 宕机，zookeeper 会选举出新的  leader。zk 集群的机制是只要超过半数的节点正常，集群就能正常提供服务。只有在 zk 节点挂得太多，只剩一半或不到一半节点能工作，集群才失效。

### 请说一下 zookeeper 中 leader 的选举算法，即 fastleaderelection 算法

[zookeeper 的选举算法](https://www.cnblogs.com/leesf456/p/6107600.html)

#### leader 的选举

Leader 选举是保证分布式数据一致性的关键所在。当 ZooKeeper 集群中的一台服务器出现以下两种情况之一时，需要进入 Leader 选举。
1. 服务器初始化启动。
2. 服务器运行期间无法和 Leader 保持连接。

下面就两种情况进行分析：
1. 服务器启动时期的 Leader 选举

    若进行 Leader 选举，则至少需要两台机器，这里选取 3 台机器组成的服务器集群为例。在集群初始化阶段，当有一台服务器 Server1 启动时，其单独无法进行和完成 Leader 选举，当第二台服务器 Server2 启动时，此时两台机器可以相互通信，每台机器都试图找到 Leader，于是进入 Leader 选举过程。选举过程如下：
    1. 每个 Server 发出一个投票。由于是初始情况，Server1 和 Server2 都会将自己作为 Leader 服务器来进行投票，每次投票会包含所推举的服务器的 myid 和 ZXID，使用(myid, ZXID)来表示，此时 Server1 的投票为 (1, 0)，Server2 的投票为(2, 0)，然后各自将这个投票发给集群中其他机器。
    2. 接受来自各个服务器的投票。集群的每个服务器收到投票后，首先判断该投票的有效性，如检查是否是本轮投票、是否来自 LOOKING 状态的服务器。
    3. 处理投票。针对每一个投票，服务器都需要将别人的投票和自己的投票进行 PK，PK 规则如下：
        * 优先检查 ZXID。ZXID 比较大的服务器优先作为 Leader。
        * 如果 ZXID 相同，那么就比较 myid。myid 较大的服务器作为 Leader 服务器。

        对于 Server1 而言，它的投票是(1, 0)，接收 Server2 的投票为(2, 0)，首先会比较两者的 ZXID，均为 0，再比较 myid，此时 Server2 的 myid 最大，于是更新自己的投票为(2, 0)，然后重新投票，对于 Server2 而言，其无须更新自己的投票，只是再次向集群中所有机器发出上一次投票信息即可。
    4. 统计投票。每次投票后，服务器都会统计投票信息，判断是否已经有过半机器接受到相同的投票信息，对于 Server1、Server2 而言，都统计出集群中已经有两台机器接受了(2, 0)的投票信息，此时便认为已经选出了 Leader。
    5. 改变服务器状态。一旦确定了 Leader，每个服务器就会更新自己的状态，如果是 Follower，那么就变更为 FOLLOWING，如果是 Leader，就变更为 LEADING。

2. 服务器运行时期的 Leader 选举
    
    在 ZooKeeper 运行期间，Leader 与非 Leader 服务器各司其职，即便当有非 Leader 服务器宕机或新加入，此时也不会影响 Leader，但是一旦 Leader 服务器挂了，那么整个集群将暂停对外服务，进入新一轮 Leader 选举，其过程和启动时期的 Leader 选举过程基本一致。假设正在运行的有 Server1、Server2、Server3 三台服务器，当前 Leader 是 Server2，若某一时刻 Leader 挂了，此时便开始 Leader 选举。选举过程如下：
    1. 变更状态。Leader 挂后，余下的非 Observer 服务器都会将自己的服务器状态变更为 LOOKING，然后开始进入 Leader 选举过程。
    2. 每个 Server 会发出一个投票。在运行期间，每个服务器上的 ZXID 可能不同，此时假定 Server1 的 ZXID 为 123，Server3 的 ZXID 为 122；在第一轮投票中，Server1 和 Server3 都会投自己，产生投票(1, 123)，(3, 122)，然后各自将投票发送给集群中所有机器。
    3. 接收来自各个服务器的投票。与启动时过程相同。
    4. 处理投票。与启动时过程相同，此时，Server1 将会成为 Leader。
    5. 统计投票。与启动时过程相同。
    6. 改变服务器的状态。与启动时过程相同。

### zookeeper 在重新选举 leader 的时候，还可以继续执行事务请求吗？

不会，即使选举结束之后也需要先进行数据同步再执行事务请求

### 说一下为什么会存在 zookeeper，它可以用在哪里？

zookeeper 的应用场景如下：数据发布与订阅（配置文件的管理）、分布式锁、分布式选举、分布式日志收集、命名服务、集群管理。

数据发布与订阅/配置信息管理：典型的应用场景为数据库切换。配置信息一般较小，集群中各个节点共享，且数据内容在运行时会动态变化。将配置信息存储在 zookeeper 集群中，每个节点开机时从 zookeeper 集群中获取配置信息，同时在 zookeeper 的相应 znode 上注册 watcher 监听，当配置信息发生变化时，zookeeper 会给节点发送 watcher 通知，客户端再去重新获取。此应用场景下的特点：数据量小、数据内容运行时实时变化、各机器共享数据。

负载均衡：动态 DNS 服务为例：当应用的机器在一定规模范围之内时可以使用本地 host 绑定来实现域名解析。但是当域名变更频繁且规模较大时存在缺陷。此时，可以利用 zookeeper 实现。

命名服务：比如 RPC 中的服务器列表等。可以通过一个资源引用的方式获得对资源的使用与定位。即为分布式系统中的机器或服务等提供一个唯一的全局 id。在分布式情况下采用数据库主键类似的全局 id 不方便，且只能保证局部全局唯一。首先依据任务不同类型创建类型节点，当需要申请全局 id 时，在相应的节点下创建顺序节点，最后返回后与类型拼接在一起就可以实现全局唯一 id。若采用 uuid 实现，每个 id 过长且含义不明。

集群管理：包括集群的监控与控制。例如当集群增加机器时，在相应的 cluster 节点下创建一个新的临时节点，客户端在 cluster 注册 watcher 监听，增加节点后便可以等到变更的通知。

分布式日志系统的管理：传统的架构是将所有需要收集的机器分为不同的组，每个组使用一个日志收集器。需要满足源机器的动态变化以及收集器的动态变化。在 zookeeper 中创建要给收集器的根节点 root，每一个收集器启动时在 root 节点下创建一个持久节点（没有使用临时节点，所以为了验证存活性，在每个收集器节点下创建一个状态节点），所有收集器创建结束后系统根据 root 节点下子节点的数量将日志源机器分成对应的若干组并分配在相应的子节点下。同时每个子节点创建一个 status 子节点用于记录该收集器的负载程度及状态信息，每个收集器都会定时地向该节点写入自己的状态信息，通常是进度信息，日志系统根据该节点最后更新时间来判断对应的收集器是否存活。如果某个收集器挂了则将其所有的任务进行转移。若收集器挂掉，则可以将该收集器下的机器分配到其它负载程度较低的节点下。若新加入节点，转移时可以根据 status 中的负载程度将任务转移到负载程度较低的节点下。

master 选举：临时节点。如果通过关系型数据库的话，当 master 挂了之后其他节点不会感知。使用 zookeeper，每天在根节点下创建一个日期节点，集群中所有的机器同时在该节点下创建一个相同的临时节点，只有一个创建成功，该机器为 master。其他机器注册 watcher 监听，当 master 挂了之后，其他机器节点再去重复上述步骤获取 master。

分布式锁：排他锁：所有申请锁的机器，在同一个 znode 节点下创建同一个子临时节点，同时只有一个机器创建成功，该机器获得锁。当该机器宕机或者锁使用结束后自动删除该节点。其他机器通过 watcher 获得该通知重新去申请锁。

共享锁：创建顺序临时节点。

分布式队列：临时顺序节点，监听比自己小的节点；分布式屏障：监听上一次节点。

### zookeeper 可以做横向扩展吗？可以通过增加机器增加集群的性能吗？

在 zookeeper 集群中，所有的事务请求都是由 leader 处理，通过横向扩展可以增加集群读的性能，但是不会增加集群的事务处理能力。

但是 zookeeper 对于水平扩容方面做的并不好，需要进行整个集群的重启。两种重启方法：整体重启和逐台重启（重启过程会保证集群对外的正常服务）

水平扩容：购买更多的服务器；纵向扩容：购买更好的服务器。

### zookeeper 在 yarn 框架中如何实现避免脑裂的？

在 yarn 框架的 resourcemanager 中利用 zookeeper 节点的 ACL 权限信息实现。

假设 yarn 在集群中有两个 resourcemanager，不同的 resourcemanager 之间是通过竞争创建锁节点实现准备状态的确定。假设当前有两个 resourcemanager：m1, m2。当前 m1 为 active，若此时其假死，zookeeper 将会把 m1 的锁节点删除。m2 成为 active，并创建自己的锁节点。在创建锁节点时必须携带自己的 ACL 信息。当 m1 恢复之后，发现当前锁节点不是自己创建的锁节点，将自己转化为 standby 状态。

### 讲一下 zookeeper 如何保证数据的一致性

1. 保证数据一致性有两种情况：第一重新选取 leader 之后的数据同步；第二 leader 处理完事务请求后与 follower 保持数据同步
2. 首先分三个角色，事务请求全部由 leader 处理。当 leader 收到请求后，将请求事务转化为事务 proposal，由于 leader 会为每一个 follower 创建一个队列，将该事务放入响应队列，保证事务的顺序性。之后会向队列中顺序向其他节点广播该提案，follower 收到后会将其以事务的形式写入本地日志中，并向 leader 发送反馈 ack。leader 会等待其他 follower 的回复，当收到一半以上的 follower 响应时，leader 会向其他节点发送 commit 消息，同时 leader 提交该提案。

### 简述 paxos 算法与 ZAB 协议的联系与区别？

相似之处：
1. 都有类似于 leader 的角色负责协调集群
2. leader 或者 proposer 都是只要集群中超过一半的 follower 做出正确的反馈则提交事务
3. zab 于 paxos 的事务或者提案都有一个 epoch 周期，即选举周期。

区别：zab 协议和 paxos 算法的本质区别在于，两者的设计目标不太一样。zab 协议主要用于构建一个高可用的分布式数据主备系统，例如 zookeeper，而 paxos 算法则是用于实现分布式一致性。

### 简述 zookeeper 的内存模型

zookeeper 像一个内存数据库，在内存中的模型是基于树的结构。主要由 dataTree 和 dataNode 组成。其中 dataTree 是整个树的核心，它是一个独立的组件，不与任何网络、客户端以及请求事务相关。dataTree 中以 CurrentHashMap 的形式存储着这个树的所有节点及其对应的路径，对于临时节点单独放在一个 CurrentHashMap 中。dataNode 是最小的存储单元，保存着节点的数据、ACL、父节点和子节点列表。

对目标节点的查找并不是使用树的结构层层查找，而是在 CurrentHashMap 中根据路径名查找 DataNode，提高了查找效率。