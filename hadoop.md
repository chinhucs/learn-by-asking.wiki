### 直接看知识点，未免感觉枯燥，通过提出一系列问题，然后去搜索、思考，然后得到解答，或许更有意思。

### 简述 HDFS 中的接口类型

客户端相关接口：ClientProtocol（客户端与名字节点）、ClientDataNodeProtocol（客户端与数据节点之间）

服务器端相关接口：DataNodeProtocol（数据节点与名字节点）、IntelDataNodeProtocol（数据节点之间）、NameNodeProtocol（名字节点与第二名字节点）

安全相关接口：

HDFS 不同角色之间的通信方式有三种：RPC、HTTP、Socket

### Fsimage 与 EditLog？

HDFS 中的 NameNode 被称为元数据节点，DataNode 被称为数据节点。NameNode 维护了文件与数据块的映射表以及数据块与数据节点的映射表，而真正的数据是存储在 DataNode 上。对于 NameNode 如何存储这些信息，它维护两个文件，一个是 fsimage，一个是 editlog。
* fsimage 保存了最新的元数据检查点，在 HDFS 启动时加载 fsimage 的信息，包含了整个 HDFS 文件系统的所有目录和文件信息。对于文件来说，包括了数据块描述信息、修改时间、访问时间等；对于目录来说，包括修改时间、访问权限控制信息（目录所属用户，所在组）等
* editlog 主要是在 NameNode 已经启动情况下对 HDFS 进行的各种更新操作进行记录，HDFS 客户端执行所有的写操作都会被记录到 editlog 中。

NameNode 起来之后，HDFS 中的更新操作会重新写到 edits 文件中，因为 fsimage 文件一般都很大（GB 级别的很常见），如果所有的更新操作都往 fsimage 文件中添加，这样会导致系统运行十分缓慢，对于更新操作都会记录在 editlog 中，为了避免 editlog 不断增大，secondary namenode 会周期性合并 fsimage 和 edits 成新的 fsimage，新的操作记录会写入新的 editlog 中，这个周期可以自己设置（editlog 到达一定大小或者定时）。

fsimage 包含 Hadoop 文件系统中的所有目录和文件 idnode 的序列化信息，所以如果 fsimage 丢失或者损坏了，那么即使 DataNode 上有块的数据，但是我们没有文件到块的映射关系，我们也无法用 DataNode 上的数据。所以定期及时地备份 fsimage 和 edits 文件非常重要。

### fsimage 与 editlog 合并过程？

1. secondary namenode 通过周期性（五分钟），通过 getEditLog 获取 editlog 大小，当其达到合并的大小时通过 RollEditLog 方法进行合并。
2. namenode 停止使用 edits 文件，并生成一个新的临时的 edits.new 文件。
3. Secondarynamenode 通过 namenode 内建的 Http 服务器，以 get 的方式获取 edits 与 fsimage 文件。Get 方法中携带着 fsimage 与 edits 的路径。
4. Secondaryname 将 fsimage 载入内存并逐一执行 edits 中的操作，生成新的 fsimage 文件。
5. 执行结束后，会向 namenode 发送 http 请求，告知 namenode 合并结束，namenode 通过 http post 的方式获取新 fsimage 文件。
6. Namenode 更新 fsimage 文件中记录检查点执行的时间，并改名为 fsimage 文件。
7. Edit.new 文件更名为 edit 文件。

注：由此可知 namenode 与 secondarynamenode 有着相似的内存需求，因为 secondarynamenode 也会将 fsimage 载入内存，因此 secondarynamenode 需要运行在一台专门机器上。

### 讲一下 HDFS 是如何容错的

HDFS 会把一个很大的文件分块（与传统的文件系统类似），存放在不同的 DataNode 上。不过这个块是个逻辑概念，比较大，默认是 64M。
Hadoop 以“管理者-工作者”模式运行。NameNode 就是管理者，它保存了文件系统中所有文件以及目录信息。也记录了每个文件的分块信息。但这些分块具体在哪些机器上存储则由 DataNode 自己上报。

容错分为两种，NameNode 容错和 DataNode 容错

#### NameNode的容错：

所有的文件访问都要通过 NameNode 来进行，所以 NameNode 至关重要。一旦 NameNode 发生毁坏，则整个系统都不可用。HDFS 提供了两种容错机制来保证 NameNode 的可用性：
1. 第一种方法是把文件元数据写入 NFS，备份在另一台机器上。备份操作是同步的，原子的。
2. 第二种方法是运行辅助的 NameNode，不过这个 NameNode 并不提供服务，它只是把操作日志 Merge 到 Metadata 中，但是如果主 NameNode 失效，总是有一部分数据来不及 Merge，会造成数据丢失。所以一般的做法还是把 NFS 中备份的数据拷贝到这个 NameNode，并作为主 NameNode 运行。

#### DataNode容错：

DataNode 以数据块作为容错单位，通常一个数据块会被复制到三个 DataNode 上去。一旦某个数据块访问失效，则去其他备份的机器上去读取。并且会把这个数据块再进行一次复制，以达到备份标准。
也就是说，DataNode 不是在机器级别上进行备份，而是在数据块级别上进行备份，这样就大大节省了机器数量。