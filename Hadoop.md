### 直接看知识点，未免感觉枯燥，通过提出一系列问题，然后去搜索、思考，然后得到解答，或许更有意思。

### 简述 HDFS 中的接口类型

客户端相关接口：ClientProtocol（客户端与名字节点）、ClientDatanodeProtocol（客户端与数据节点之间）

服务器端相关接口：DatanodeProtocol（数据节点与名字节点）、InterDatanodeProtocol（数据节点之间）、NamenodeProtocol（名字节点与第二名字节点）

安全相关接口：

HDFS 不同角色之间的通信方式有三种：RPC、HTTP、Socket

### HDFS 中在 ClientProtocol 中出现的基本概念的抽象

#### 与数据块相关：

数据块：在 HDFS 中抽象为 Block，包含三个成员变量：blockId，numBytes（文件数据大小），generationStamp（数据块版本号，每次对数据块的修改，版本号都会修改，用于数据一致性检查，具有相同 blockid 但版本号不同的数据块至少有一个是无效的，需要删除）。数据块的名字为 blk_blockid。

LocatedBlock：已经确定了存储位置的数据块。成员变量有：Block、数据块所在节点信息 locs、数据块在对应文件中的偏移量 offset。locs 是一个类型为 DatanodeInfo 的数组，包含了所有可用的数据块位置。

LocatedBlocks：可用于一次定位多个数据块，包含一系列的 LocatedBlock 对象。

BlockLocalPathInfo：用于 HDFS 数据块本地读优化。当数据块与客户端位于同一台机器时，不通过数据节点读数据，而是直接本地读。

#### 与 Datanode 相关：

DatanodeID：用于在集群中唯一确定某一数据节点。可以从中获得数据节点的主机地址。

DatanodeInfo：提供附加状态信息，包括容量、已使用容量、剩余容量、数据节点在集群中的位置、数据节点状态等信息。

### HDFS ClientProtocol 接口

客户端与名字节点的通信协议定义在这个接口中。主要有两种：用于实现 Hadoop 文件系统相关功能的能力；用于对 HDFS 状态进行查询、设置的能力。
* 与 Hadoop 文件系统相关：可以细分为三类，包括文件/目录元数据部分的操作、写文件相关的操作和读文件相关的操作。ClientProtocol 中包含的元数据操作接口函数，和 Hadoop 抽象文件系统中相应的方法有着对应的关系。客户端读文件时，名字节点配合的工作比较少，只涉及getBlockLocations() 和 reportBadBlocks() 两个方法。写文件涉及方法较多，用于打开文件的 create()、append()、用于追加数据块的 addBlock()、abandonBlock()、持久化文件信息的 fsync()、关闭文件的 complete()、租约相关的方法。
* HDFS 状态相关：用于管理 HDFS 状态，实现多功能工具 dfsadmin 的接口方法

### HDFS ClientDatanodeProtocol 接口

该接口只有三个方法：recoverBlock(), getBlockInfo(), getBlockLocalInfo()

recoverBlock()：用于客户端在向数据块写入数据的过程中，如果某个副本所在数据节点出现错误，调用此方法。从正常的数据节点中找到恢复点，然后才能继续输出数据。

### HDFS DatanodeProtocol 接口

数据节点与名字节点之间的通信，数据节点是客户端，名字节点是服务器端。

Namenode 维护整个文件系统的文件目录树，以及每个文件对应的数据块列表，这些存储于本地文件系统中。而 HDFS 工作时需要的数据块所在的数据节点信息，则在名字节点每次启动时都会重建。Datanode 在启动后需要向 Namenode 汇报自己当前存储的数据块信息，后续工作过程也会不断向 Namenode 更新数据块信息。

#### 1. 基础类：DatanodeRegistration 类 和 NameSpaceInfo 类

DatanodeID 唯一确定集群中的一个 Datanode。DatanodeRegistration 类继承自 DatanodeID，同时增加了成员变量 StorageInfo。StorageInfo 是一个类，记录的是整个 HDFS 集群的信息，和数据节点无关。StorageInfo 包括三个成员变量：layoutVersion（保存了 HDFS 存储系统信息结构的版本号）、namespaceID（存储系统的唯一标识符）、cTime（该存储系统的创建时间）。

NameSpaceInfo 继承自 StorageInfo，引入了 buildVersion 和 distributedUpgradeVersion。buildVersion 保存了系统构建的（subversion）版本号，distributedUpgradeVersion 则用于数据节点升级前进行的版本检查。NamespaceInfo 中包含的信息是整个 HDFS 集群的信息，和具体的数据节点没有关系。

#### 2. 握手、注册以及数据块上报和心跳

数据节点启动时，会和名字节点先进行握手，使用的是 DatanodeProtocol 接口的无参数方法 versionRequest()，该方法返回一个 NameSpaceInfo 对象。数据节点的启动，可以是一般启动，也可以是为了升级而启动，如果是为了升级而启动，则不会有后续的数据节点注册。同时，握手时会检查名字节点数据节点的构建版本号是否一致，如不同会导致数据节点退出。

注册是数据节点投入正常工作前需要进行的必要步骤，数据节点通过远程方法 DatanodeProtocol.register() 向名字节点注册，其输入参数是一个 DatanodeRegistration 对象，该对象提供了进行注册的数据节点标识 DataNodeID 和存储系统信息 StorageInfo，同时返回一个 DatanodeRegistration 对象，携带了对应的信息，供 Datanode 后续处理逻辑使用。

注册成功之后，数据节点通过 DatanodeProtocol 中的 blockReport() 方法上报它所管理的全部数据块信息，帮助名字节点建立数据块和数据节点的映射关系。blockReport() 需要两个参数，第一个参数是一个 DatanodeRegistration 对象，用于标识数据节点的身份。第二个是一个长整型数组，包含数据块的信息。上报的为什么不是一个 Block 数组呢？我们知道，Block 对象有三个长整型成员变量，把它们放在一个长整型数组中，名字节点接收到信息时，就不需要创建大量的 Block 对象，而只需要使用一个工作对象，不断从数组里抽取出数据块，即可处理 blockReport() 上报的所有信息，减少了名字节点的负担。blockReport() 方法返回一个 DatanodeCommand 对象，其携带名字节点的指令。名字节点就是通过 DatanodeCommand 对象在 Namenode 与 Datanode 之间传递命令，是所有名字节点对数据节点指令的基类。

上报之后，Datanode 通过 sendHeartBeat() 方法与 Namenode 通过心跳进行通信，携带自身信息的 DatanodeRegistration 对象以及当前 Datanode 的状态，返回一个 DatanodeCommand 数组，它带回来一些列的名字节点指令。

#### 3. 与数据块操作相关的方法

reportBadBlock() 方法。数据块存储在数据节点上，可能由于各种原因导致数据块损坏，HDFS 使用循环冗余校验进行错误检验。当发现数据块有问题，也就是校验出错时，就会通过 reportBadBlocks() 上报给名字节点。上报时，提供给名字节点的信息是一组 LocatedBlocks 对象，其包括了 Block 及其位置信息。名字节点根据这些信息，移除发生错误的数据块，以保证整个系统数据的完整性。

blockReceived() 方法。该方法向 Namenode 报告已经完整地接收了一些数据块。接收的来源既可以是用户往 HDFS 上写文件时获得的数据块，也可以是其他的数据节点。第一个参数是标识了数据节点的 DatanodeRegistration 对象，第二个参数是一个 Block 数组，包含了已接收数据块的信息。blockReceived() 方法可以一次上报多个已经完整接收的数据块。在正常的数据块写入的过程中，数据节点只需要使用 blockReceived() 方法向名字节点确认数据块的接收情况，不涉及其他接口，是比较忙的一个 DatanodeProtocol 方法。在数据写入的过程中，会向名字节点上报正在写状态的数据块状态，以帮助名字节点进行租约恢复。

### HDFS InterDatanodeProtocol 接口

数据节点与数据节点之间的接口，通过这个接口进行数据块恢复，保证数据的一致性。

### HDFS NamenodeProtocol 接口

调用者有两个，一个是 SecondaryNamenode，一个是 HDFS 工具：均衡器 balancer。

1. 均衡器使用 NamenodeProtocol 中的 getBlocks() 方法和 getBlocksKey() 方法

getBlocks() 可以获取一个数据节点上的一系列的数据块及其位置信息，根据这些返回值，均衡器可以把数据块从该数据节点移动到其他数据节点，以达到平衡各个数据节点数据块数量的目的；getBlockKeys() 用于支持这个过程中需要的安全性。

2. SecondaryNamenode：

getEditLogsize() 获得编辑日志文件的大小，如果很小，第二名字节点就不需要合并镜像数据和编辑日志。

第二命名节点通过 rollEditLog 通知名字节点开始一次合并过程。此时名字节点会停止使用当前的编辑日志，并启用新的日志文件，以方便第二名字节点通过基于 HTTP 的流式接口，获取待合并的命名空间镜像和镜像编辑日志。合并之后 SecondaryNamenode 通过 HTTP 并上传元数据镜像。合并结束后，远程无参的 rollFsImage() 方法被调用，Namenode 进行一些必要的处理完成合并。

Namenode 有内建的 HTTP 服务器，当需要下载 fsimage 和 editlog 时，SecondaryNamenode 使用内建的 HTTP 服务器的 get 操作获取数据。合并完成后通知 Namenode，Namenode 以 get 的方式从 SecondaryName 下载新的 fsimage。

### Fsimage 与 EditLog？

HDFS 中的 Namenode 被称为元数据节点，Datanode 被称为数据节点。Namenode 维护了文件与数据块的映射表以及数据块与数据节点的映射表，而真正的数据是存储在 Datanode 上。对于 Namenode 如何存储这些信息，它维护两个文件，一个是 fsimage，一个是 editlog。
* fsimage 保存了最新的元数据检查点，在 HDFS 启动时加载 fsimage 的信息，包含了整个 HDFS 文件系统的所有目录和文件信息。对于文件来说，包括了数据块描述信息、修改时间、访问时间等；对于目录来说，包括修改时间、访问权限控制信息（目录所属用户，所在组）等
* editlog 主要是在 Namenode 已经启动情况下对 HDFS 进行的各种更新操作进行记录，HDFS 客户端执行所有的写操作都会被记录到 editlog 中。

Namenode 起来之后，HDFS 中的更新操作会重新写到 edits 文件中，因为 fsimage 文件一般都很大（GB 级别的很常见），如果所有的更新操作都往 fsimage 文件中添加，这样会导致系统运行十分缓慢，对于更新操作都会记录在 editlog 中，为了避免 editlog 不断增大，secondary namenode 会周期性合并 fsimage 和 edits 成新的 fsimage，新的操作记录会写入新的 editlog 中，这个周期可以自己设置（editlog 到达一定大小或者定时）。

fsimage 包含 Hadoop 文件系统中的所有目录和文件 idnode 的序列化信息，所以如果 fsimage 丢失或者损坏了，那么即使 Datanode 上有块的数据，但是我们没有文件到块的映射关系，我们也无法用 Datanode 上的数据。所以定期及时地备份 fsimage 和 edits 文件非常重要。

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

HDFS 会把一个很大的文件分块（与传统的文件系统类似），存放在不同的 Datanode 上。不过这个块是个逻辑概念，比较大，默认是 64M。
Hadoop 以“管理者-工作者”模式运行。Namenode 就是管理者，它保存了文件系统中所有文件以及目录信息。也记录了每个文件的分块信息。但这些分块具体在哪些机器上存储则由 Datanode 自己上报。

容错分为两种，Namenode 容错和 Datanode 容错

#### Namenode的容错：

所有的文件访问都要通过 Namenode 来进行，所以 Namenode 至关重要。一旦 Namenode 发生毁坏，则整个系统都不可用。HDFS 提供了两种容错机制来保证 Namenode 的可用性：
1. 第一种方法是把文件元数据写入 NFS，备份在另一台机器上。备份操作是同步的，原子的。
2. 第二种方法是运行辅助的 Namenode，不过这个 Namenode 并不提供服务，它只是把操作日志 Merge 到 Metadata 中，但是如果主 Namenode 失效，总是有一部分数据来不及 Merge，会造成数据丢失。所以一般的做法还是把 NFS 中备份的数据拷贝到这个 Namenode，并作为主 Namenode 运行。

#### Datanode容错：

Datanode 以数据块作为容错单位，通常一个数据块会被复制到三个 Datanode 上去。一旦某个数据块访问失效，则去其他备份的机器上去读取。并且会把这个数据块再进行一次复制，以达到备份标准。
也就是说，Datanode 不是在机器级别上进行备份，而是在数据块级别上进行备份，这样就大大节省了机器数量。

### HDFS 是如何存储信息的，如果用户想 hdfs 写入数据，请讲一下整个写入的过程。

HDFS 包括 Namenode、SecondaryNamenode、Datanode。

其中 Namenode 节点维护整个文件系统的文件目录树、文件/目录的元信息以及文件数据块的索引信息。这些信息以两种形式存储：fsimage 和 editlog。fsimage 保存着某一时刻文件系统的文件目录树、文件/目录的元信息以及文件数据块索引，之后的修改保存在 editlog 中。注意与 Datanode 节点相关的信息并不保存在 Namenode 节点的本地文件系统中，而是系统启动时，通过 Datanode 启动时的上报来更新 Namenode 上的映射表。

SecondaryNamenode：定期合并 fsimage 与 editlog，不记录任何 HDFS 的实时变化。

Datanode：Datanode 启动时，每个 Datanode 对本地磁盘进行扫描，将本 Datanode 上保存的 block 信息汇报给 Namenode，Namenode 将接收到的 block 信息以及该 block 所在的 Datanode 信息等保存在内存中。Datanode 启动后向 Namenode 注册，通过后周期性（1 小时）地向 Namenode 上报所有地块信息。

#### 写入的过程
1. 首先客户端通过 DistributedFileSystem 对象调用 create 方法创建文件。这时 DistributedFileSystem 会创建一个 DFSOutPutStream，通过 RPC 调用让 Namenode 执行同名方法，在文件系统的命名空间中创建一个文件，并记录创建操作到 editlog 中，此时文件还没有相应的数据块。
2. 在创建文件时，Namenode 会检查这个文件是否存在以及客户端是否拥有对该文件的权限。若检查通过，Namenode 会为新创建的文件记录一条记录，否则向客户端抛出异常。
3. 远程同名 create 方法执行结束后，DistributedFileSystem 会向客户端返回一个封装了 DFSOutputStream 的 FSDataOutputStream 对象，客户端可以开始写入数据。
4. 由于此时只是创建一个空的文件，客户端通过调用 addBlock 方法向 Namenode 申请数据块，返回一个 locatedBlock 对象，里面的 locs 数组包含了数据块及其副本的信息。
5. 客户端通过 DFSOutputStream 与 Datanode 建立数据流管道。
6. 客户端在写之前会将数据分成一个个数据包，放入数据队列中，发往数据流管道。
7. 数据包会写入管道中的第一个 Datanode，第一个 Datanode 将数据写入第二个，依次类推。当数据包写入第一个 Datanode 后，会从数据队列中删除，加入到确认队列中。
8. 同时也维护一个确认队列，当收到了所有的 Datanode 的写成功的确认信息，则在确认队列中将该数据包删除。
9. 当数据块写满后，会通过 blockReceive 方法向 Namenode 提交已经写完的数据块。若此时数据队列中还有数据未写完，则继续通过 addBlock 方法向 Namenode 申请数据块，继续上述步骤。
10. 当全部写完之后，通过 complete 方法通知 Namenode 节点关闭文件，完成数据的写入。

细节：打开一个 DFSOutputStream 流，Client 会写数据流到内部的一个缓冲区中，然后数据被分解成多个 packet，每个 packet 大小为 64K 字节，每个 packet 又由一组 chunk 和这组 chunk 对应的 checkSum 数据组成，默认 chunk 大小为 512 字节，每个 checkSum 是对 512 字节数据计算的校验和数据。

当 Client 写入的字节流数据达到一个 packet 的长度，这个 packet 会被构建出来，然后会被放入到队列 dataQueue 中，接着 DataStreamer 线程会不断地从 dataQueue 队列中取出 packet，复制发送到 pipeline 中的第一个 Datanode 上，并将该 packet 从 dataQueue 队列中移到 ackQueue 队列中。ResponseProcessor 线程接收从 Datanode 发送过来的 ack。如果是一个成功的 ack，表示复制 pipeline 中的所有 Datanode 都已经接收到这个 packet，ResponseProcessor 线程将 packet 从队列 ackQueue 中删除。

在发送的过程中，如果发生错误，所有未完成的 packet 都会从 ackQueue 队列中移除掉，然后重新创建一个新的 pipeline，排除掉失败的那些 Datanode 节点，接着 DataSteamer 线程继续从 dataQueue 队列中发送 packet。

### 在向 HDFS 中写数据的时候，当写某一个副本的时候出错怎么处理？
1. 首先会关闭管道。
2. 将已经发送到管道中但是没有收到确认的数据包重新写回数据队列，这样无论哪个节点发生故障，都不会发生数据丢失。这个过程是在确认队列中将未收到确认的数据包删除，写回到数据队列。
3. 然后当前正常工作的数据节点将会被赋予一个新的版本号（利用 namenode 中租约的信息可以获得最新的时间戳版本），这样故障节点恢复后由于版本信息不对，故障 Datanode 恢复后会被删除。
4. 在当前正常的 datanode 中根据租约信息选择一个主 Datanode，并与其他正常 Datanode 通信，获取每个 Datanode 当前数据块的大小，从中选择一个最小值，将每个正常的 Datanode 同步到该大小。然后重新建立管道。
5. 在管线中删除故障节点，并把数据写入管线中剩下的正常的 Datanode，即新的管道。
6. 当文件关闭后，namenode 发现副本数量不足时会在另一个节点上创建一个新的副本。

### HDFS 的读流程。
1. 客户端通过 FileSystem.open() 方法打开想要读取的文件，其实是 DistributedFileSystem 通过 RPC 与 Namenode 通信打开文件。创建输入流 FSDataInputStream 给客户端。客户端利用这个输入流读取数据。
2. 客户端在读数据时，首先调用 getBlockLocations() 方法，通过 RPC 调用与 Namenode 通信，获取文件起始块的位置，包括其副本的节点信息，这些信息根据与客户端的距离进行了简单的排序（排序主要是通过两个节点间的带宽）。
3. 客户端通过输入流的 read() 方法在相应的 Datanode 上读取数据。当到达块的末端时，DFSInputStream 会关闭和数据节点的连接，再次通过 getBlockLocations() 方法获取下一个数据块的节点信息。
4. 读取结束后通过 close() 方法关闭输入流。
5. 在读数据的过程中如果某个数据块被客户端读取，则向相应的 Datanode 发送 sucess 反馈。每个 Datanode 有一个数据块扫描器，会周期性校验该 Datanode 上数据块是否正常。客户端读取数据后如果没错，则会向 Datanode 发送 sucess 的反馈，这样数据块扫描器扫描该数据块则可以跳过，提高效率。

读过程发生错误：当读过程中节点出现故障，客户端会尝试从其他数据节点读取信息，同时记住故障节点，并通过 reportBadBlock() 方法上报给 Namenode。

### HDFS 读数据和写数据

当客户端需要读数据时，需要与 Datanode 建立 TCP 连接，由于 TCP 是基于字节流的，没有消息边界的概念，因此在流上建立数据帧并通过数据帧来交互信息。包括三种数据帧：读请求帧、读应答的应答头、数据包。

写数据时，会将通过 addBlock() 方法返回的 locatedBlock 中的 locs 信息组成一个管道。建立管道的过程需要用到写请求帧。数据会被拆成数据包写入数据队列，数据队列中的数据先写入管道中的第一个节点，第一个节点写入第二个，依次类推。同时维护一个确认队列，确认包由最后一个节点产生逆流向上传递，沿途的节点只有在确认本地写成功之后才会向上游传递，直达数据源。首先客户端需要发送写请求，该帧中没有偏移量，所以只能添加数据不能修改数据。帧中的 pipeline 制定了管道的大小。如果数据源是客户端，则 clientName 字段会被赋予客户的 name；如果数据源是某个数据节点（意味着正在复制），则为空，同时 hasScrDatanode 置位，这种情况下紧接着是数据源节点信息 DatanodeInfo。为了实现管道，还需要包括 numsTarget 和 Target。Target 是数据目标列表，NumsTarget 是这个列表的大小，若为零，意味着当前节点为管道中的最后一个节点，否则，数据目标列中的第一项就是当前数据节点的下一个节点。

请求写应答：由最后一个节点开始，往客户端方向发送，管道上的每一个节点都会等待该应答之后才会开始接受数据。应答中有附加信息，包括出错的数据节点信息（结合 abandon 方法）。

### HDFS 源码实现中有哪些优化？
1. 在 ClientProtocol 中的 getBlockLocations() 方法一次返回多个数据块，有效降低名字节点的负载。
2. 在 Datanode 启动时，需要握手、注册、上报数据块信息。在上报数据块信息时，Datanode 通过 blockReport() 方法汇报其所拥有的数据块信息，两个参数，第一个参数为 DatanodeRegistration，第二个参数是一个长整型数据，包含块的信息，而不是 Block 数组。若为 Block 数组，Namenode 接收到后需要创建大量 Block 对象。Block 对象有三个长整型成员变量，可以把它们放在一个长整型的数组中，这样 Namenode 就不需要创建大量 Block 对象，减少 Namenode 的负担。
3. 写数据时的管道设计，由管道中的上游节点向下游节点传输数据，充分利用网络带宽。
4. 在 blockSender 读取数据时，可以选择通过零拷贝进行数据的发送。
5. 数据块扫描器的优化，利用客户端读数据的返回码

### HDFS 数据节点目录结构

在第一次启动 HDFS 集群是需要先格式化 Namenode，让 Namenode 建立对应的文件结构，以后不需要执行。数据节点的目录文件结构：数据节点可以管理多个目录结构，可以通过 dfs.data.dir 配置指定，这些目录结构作为数据块的保存目录。

#### 1. hdfs.data.dir 包括四个目录和两个文件
1. 四个目录：
 * blocksBeingWritten：用于保存正在写入的数据块，与 temp 不同之处是该目录不是客户端发起的写
 * Temp：用于记录正在写入的数据块，该写入过程是由于数据块复制产生，由一个数据节点写入另一个数据节点
 * Current：用于保存已经写入并提交的数据块，校验信息已经数据块扫描器用到的文件和 version 文件（包含 HDFS 运行时的版本信息）
 * Detach：与系统升级相关的目录。

数据块最开始写入时处于 blocksBeingWritten 或者 temp 状态，当数据顺利写入后会迁移为 current。

2. 两个文件
 * Storage：保存了提示信息，系统版本相关
 * in_use_lock：表明目录已经被使用，是一种锁机制。如果停止数据节点，该文件会消失。防止两个数据节点实例共享一个目录。

#### 2. 细节

Current：该目录中既包含目录也包含文件。大部分文件以 blk 为前缀。文件有两种类型，一类是以 blk 为前缀的数据块文件，另一类是校验信息文件，用于保存数据块的校验信息。当目录中的数据块达到了一定规模时，会创建一个子目录，用于保存新的数据块和校验信息。默认是 64 个数据块（128 个文件）。同时一个目录下最多有 64 个子目录。这样既保证了目录的深度不会太深影响检索，同时确保每个目录中的数据块是可控的。

其中 current 还包括了三个特殊的文件：version，包含了运行的 HDFS 版本信息（storageInfo 中的三个信息）、节点类型（数据节点还是名字节点）以及 Namenode 对于 Datanode 的标志信息 storageID，集群中的每个 Datanode 拥有不同的 storageID。还有两个数据块扫描需要的文件。

因为 Datanode 与 Namenode 都有通用的存储服务，因此继承自 storageInfo 的抽象子类 storage 为数据节点名字节点提供通用服务。

### 说一下 Namenode 中维护的元数据中都存储了哪些信息？

文件名、副本数量、每一个块的 Datanode 位置。

Namenode 中对数据块的索引的元信息内容包括：文件路径--副本数量--{[blk_1:h1,h1,h2],[blk_2:h1,h1,h2],[blk_3:h1,h1,h2]}

Namenode 作用：
1. Namenode 管理文件系统的命名空间，维护文件的数据块索引，管理这些信息的文件有两个，分别是 Namenode 镜像文件（namespace image）和操作日志文件（editlog），这两个文件也会被持久化存储在本地磁盘
2. Namenode 记录着每个文件中各个块所在的数据节点的位置信息，但是它并不持久化存储这些信息，因为这些信息都会在系统启动时从数据节点重建。

fsimage 用于存储文件系统的目录，元数据以及文件的数据块索引，即每一个文件的数据块列表。后续对这些数据的修改写进 editlog。但是数据块与数据节点的对应关系并不会持久化到本地。而是系统启动后，有 Datanode 向 Namenode 发送心跳，上报自己所包含的数据块。

### 讲一下 Hadoop 与 Spark 的区别

Hadoop 适合用于离线处理，不适合进行实时数据处理。Hadoop 将中间结果输出到磁盘，大量的 IO 操作。Spark 允许中间结果写入内存。

Hadoop 为开发者提供了 map、reduce 原语，使并行批处理程序变得非常地简单和优美。Spark 提供地数据集操作类型有很多种，不像 Hadoop 只提供了 map 和 reduce 两种操作。

### 讲一下 Hadoop 和 yarn 中的任务调度算法和任务队列

Hadoop 集群中有三种作业调度算法，分别为先进先出（FIFO），公平调度算法（Fair Scheduler）和计算能力调度算法（Capacity Scheduler）

#### 先来先服务（FIFO）

Hadoop 中默认的调度器 FIFO，它先按照作业的优先级高低，再按照到达时间的先后选择被执行的作业。FIFO 比较简单，hadoop 中只有一个作业队列，被提交的作业按照先后顺序在作业队列中排队，新来的作业插入到队尾。一个作业运行完后，总是从队首取下一个作业运行。这种调度策略的优点是简单、易于实现，同时也减轻了 jobtracker 的负担。但是它的缺点也是显然的，它对所有的作业都一视同仁，没有考虑到作业的紧迫程度，另外对小作业的运行不利。

#### 公平调度策略

这种策略在系统中配置了任务槽（slot），一个任务槽可以运行一个 task 任务，这些任务就是一个大的作业被切分后的小作业。当一个用户提交多个作业时，每个作业可以分配到一定的任务槽以执行 task 任务（这里的任务槽可以理解为可以运行一个 map 任务或 reduce 任务）。如果把整个 hadoop 集群作业调度跟操作系统的作业调度相比，第一种 FIFO 就相当于操作系统中早期的单道批处理系统，系统中每个时刻只有一道作业在运行，而公平调度相当于多道批处理系统，它实现了同一个时刻多道作业同时运行。由于 linux 是多用户的，若有多个用户同时提交多个作业会怎样？在这种策略中给每个用户分配一个作业池，然后给每个作业池设置一个最小共享槽个数，什么是最小共享槽个数呢？先要理解一个最小什么意思，最小是指只要这个作业池需要，调度器应该确保能够满足这个作业池的最小任务槽数的需求，但是如何才能确保在它需要的时候就有空的任务槽，一种方法是固定分配一定数量的槽给作业池不动，这个数量至少是最小任务槽值，这样只要在作业池需要的时候就分配给它就行了，但是这样在这个作业池没有用到这么多任务槽的时候会造成浪费，这种策略实际上是这样做的，当作业池的需求没有达到最小任务槽数时，名义上是自己的剩余的任务槽会被分给其他有需要的作业池，当一个作业池需要申请任务槽的时候若系统中没有了，这时候不会去抢占别人的（也不知道抢谁的啊），只要当前一个空的任务槽释放会被立即分配给这个作业池。

在一个用户的作业池内，多个作业如何分配槽这个可以自行选择了，如 FIFO。所以这种调度策略分为两级：
* 第一级，在池间分配槽，在多用户的情况下，每个用户分配一个作业池。
* 第二级，在作业池内，每个用户可以使用不同的调度策略。

#### 计算能力调度

计算能力调度和公平调度有点类似，公平调度策略是以作业池为单位分配任务槽，而计算能力调度是以队列为单位分配 tasktracker（集群中一个节点），这种调度策略配置了多个队列，每个队列配置了最小额度的 tasktracker 数量，同公平调度策略类似，当一个队列有空闲的 tasktracker 时，调度器会将空闲的分配给其他的队列，当有空闲的 tasktracker 时，由于这时候可能有多个队列没有得到最小额度的 tasktracker 而又在申请新的，空闲的 tasktracker 会被优先分配到最饥饿的队列中去，如何衡量饥饿程度呢？可以通过计算队列中正在运行的任务数与其分得的计算资源之间的比值是否最低来判断的，越低说明饥饿程度越高。

计算能力调度策略是以队列的方式组织作业的，所以一个用户的作业可能在多个队列中，如果不对用户做一定的限制，很可能出现在多个用户之间出现严重不公平的现象。所以在选中新作业运行时候，还需要考虑作业所属的用户是否超过了资源的限制，如果超过，作业不会被选中。对于在同一个队列中，这种策略使用的是基于优先级的 FIFO 策略，但是不会抢占。

### 介绍 yarn 框架

yarn 主要由 ResourceManager、nodeManager、ApplicationMaster 构成。

yarn 总体上仍然是 Master/Slave 结构，在整个资源管理框架中，ResourceManager 为 Master，nodeManager 为 Slave，ResourceManager 负责对各个 nodeManager 上的资源进行统一管理和调度。当用户提交一个应用程序时，需要提供一个用以跟踪和管理这个应用程序的 ApplicationMaster，它负责向 ResourceManager 申请资源，并要求 nodeManager 启动可以占用一定资源的任务。由于不同的 ApplicationMaster 被分布到不同的节点上，因此它们之间不会相互影响。

### 以 MR 的任务为例，讲一下 YARN 的整个过程

Yarn 中主要角色包括：ResourceManager、ApplicationMaster、nodeManager
* ResourceManager：启动每一个 Job 所属的 ApplicationMaster，另外监控 ApplicationMaster 以及 nodeManager 的存在情况，并且负责协调集群上计算资源的分配。
* ApplicationMaster：每个 Job 有一个 ApplicationMaster，负责运行 MapReduce 任务，并负责报告任务状态
* nodeManager：负责启动和管理节点中的容器

1. 客户端向 ResourceManager 发送 Job 请求，客户端产生 Runjar 进程与 ResourceManager 通过 RPC 通信
2. ResourceManager 向客户端返回 Job 相关的资源的提交路径以及 jobID
3. 客户端将 Job 相关的资源提交到相应的共享文件系统的路径下。
4. 客户端向 ResourceManager 提交 Job
5. ResourceManager 进程对该作业进行初始化，创建多个对象对作业进行跟踪
6. 该 ApplicationMaster 进程对作业进行初始化，创建多个对象对作业进行跟踪
7. ApplicationMaster 从共享文件系统中获得计算得到的输入分片（只获取分片信息，不需要 jar 等相关资源），为每一个分片创建一个 map 以及指定数量的 reduce 对象。之后 ApplicationMaster 决定如何运行构成 MapReduce 作业的各个任务，如果作业很小，则与 ApplicationMaster 在同一个 JVM 上运行
8. 如果作业很大，则 ApplicationMaster 会为所有 map 任务和 reduce 任务向 ResourceManager 发起申请容器资源请求。请求中包含了 map 任务的数据本地化信息以及输入分片等信息。

### HDFS 常用工具

1. dfsadmin 工具：查看 hdfs 状态信息或者在 hdfs 上执行管理操作。以 hdfs dfsadmin 形式调用，且需要超级用户权限。
2. fsck 工具：hadoop 提供 fsck 工具来检查 hdfs 中文件的健康状况。该工具会查找那些在所有 datanode 中均缺失的块以及过少或过多副本的块。
3. 均衡器：随着时间的推移，各个 datanode 上的块分布会越来越不均衡。不均衡的块会降低 MapReduce 的性能，导致部分 datanode 相对更加繁忙，所以应该避免这种情况。均衡器程序是一个 hadoop 守护进程，它将块从忙碌的 datanode 移到相对空闲的 datanode，从而重新分配块。

### HDFS 数据节点的实现

业务逻辑不会在这些文件结构上直接操作，而是利用管理这些文件结构的对象上提供的服务。数据节点的文件结构管理包括两部分的内容：数据存储 dataStorage 和文件系统数据集 FSDataSet。DataStorage 专注于对数据节点存储空间生命周期的管理；而 FSDataSet 则是对数据节点逻辑相关的存储服务，比如创建数据块文件，打开文件上的输入输出流等。

#### 1. 数据存储

数据存储 dataStorage 继承自抽象类 Storage，而 Storage 继承自 StorageInfo。StorageInfo 包含集群的信息，包括 hdfs 的版本号、hdfs 的创建时间、hdfs 的系统标志，而这些信息保存在 current 目录下的 version 文件中。

在 version 文件中除了上述三个属性，还包括 storageType 和 storageID。表示是数据节点还是名字节点，以及每个节点的唯一标志 storageID。集群中的每个节点都有不同的 StorageID，用于名字节点标志数据节点。

因为每个 Datanode 都可以有多个目录，因此 storage 有个内部类 StorageDirectory，每个 StorageDirectory 对象代表一个目录。StorageDirectory 中保存着目录的根目录，目录类型以及 lock。我们知道在 Datanode 的目录结构中，current 目录下游 in_use_lock 文件锁，避免同一个目录属于多个 Datanode。该文件就是在创建 StorageDirectory 对象时其内部的 try_lock() 方法创建的，current 目录下的 in_use_lock 文件就是在 try_lock() 中创建的。当 Datanode 失效后，会释放该锁。文件锁的创建是利用 Java NIO 的 FileLock 创建 fileL，同时在 fileL 上调用 java.io.file 的 deleteOnExist 方法，当虚拟机退出时自动删除该锁，即 in_use_lock 文件。

因为 Storage 继承自 StorageInfo，我们知道在 StorageInfo 中有三个集群信息。而在 current 目录下的 version 文件中即可获取这三个信息（version 还存在其他信息）。DataStorage 主要用于对存储空间的生存期进行管理（创建目录和升级）。数据节点启动时会调用 DataStorage.Format() 创建目录，或者利用 DataStorage.doUpdata() 进行升级。

升级的过程：HDFS 的升级是利用硬链接实现的，不需要两倍大小的存储空间。系统的升级是在方法 DataStorage 中实现的。最多保留前一个版本的文件系统。
1. 将 current 目录改名为 previous.tmp
2. 调用 linkBlocks() 在新创建的 current 目录下建立到 previous.tmp 目录中数据块以及校验文件的硬链接
3. 在 current 目录下创建新的 version 文件
4. 将 previous.tmp 文件改名为 previous，完成升级
5. 此时存在着 previous 和 current 两个目录，且包含同样的数据块和校验信息，但是它们各自有自己的 version 文件
6. 如果需要回滚操作，只需要将 previous 改名为 current 就可以完成回滚。回滚时调用 doRollBack() 方法。具体过程：先将 current 改名为 remove.tmp，将 previous 改名为 current，再将 remover.tmp 删除
7. 升级提交：若不会滚，此时调用 doFinalize() 提交升级。将 previous 改名为 finalize.tmp，然后删除 finalize.tmp，完成提交。升级过程中之所以引入大量的临时文件，是因为当发生升级故障时，可以根据这些临时文件判断故障发生在哪个阶段

#### 2. 文件系统数据集（逻辑功能的实现部分）

主要负责 Datanode 逻辑相关的存储服务。FSDataSet 中的方法分为三类：与数据块操作相关、数据块校验信息相关、其他（关闭等方法）

FSDataSet 的实现借鉴了 Linux 逻辑卷管理的思想。FSDataSet 将它管理的存储空间分为三个级别：FSDir、FSVolume、FSVolumeSet。FSDir 维护着 current 目录下的子目录，FSDir 中的成员变量 children 包含了目录下的所有子目录。在 Datanode 下有多个存储目录，FSVolume 就是 dfs.data.dir 中的一项。因此系统会有一个或多个 FSVolume 对象，而这些 FSVolume 对象由 FSVolumeSet 管理。

由于存在上述内部类，其成员变量有 FSVolumeSet volumes，以及 ongoingCreates 和 volumeMap 两个 hashMap。ongoingCreates 是数据块到 ActiveFile 的映射关系，ongoingCreates 的 value 值为 ActiveFile，记录着写入的线程等信息。volumeMap 是 Block 到 DatanodeBlockInfo 的映射关系。DatanodeBlockInfo 保存着数据块的一些额外信息，包括数据块的目录，对应的文件等信息。

FSDataSet 中比较重要的方法是写入数据块和提交数据块。FSDataSet 在写入数据时会调用 writeToBlock() 方法，该方法会创建两个数据流：一个是写入到数据块的数据流，一个是写入到校验文件的数据流，调用者可以使用这两个数据流进行写数数据和校验信息。写入过程如下：
1. 通过 isValidBlock() 方法判断数据块是否有效，即满足数据块已经存在，且该数据块已提交，若有效则为 append() 操作或者数据块恢复操作。若有效首先执行数据块分离，避免在写入的过程中数据节点崩溃而导致数据不一致问题。数据分离会将需要写入的数据块复制一份。
2. 如果数据块已经在写入过程中（通过 if 判断 ongoingCreates 是否包含该 block）。如果是则不能在创建数据块，只能进行数据恢复。先将 ActiveFile 中的线程都中断停止，释放资源。在 ongoingCreates 中删除该数据块。
3. 开始为数据块创建文件，并在上下文中记录信息。如果不是恢复模式则新建数据块（即文件）；如果是恢复模式，则复用文件；如果都不是则 append。
4. 最后打开数据块的信息会被保存到 ongoingCreates 中，并创建到数据块文件以及校验信息的输入流。
5. 和 writeToBlock 对应的是 finalizeBlock，写入完成后会调用 finalizeBlock 方法提交数据块，提交到 FSDataSet，不同于 blockReveive() 方法。首先将数据文件和校验文件移动到 current 目录下，同时将信息保存在 volumMap 中并删除在 ongoingCreates 中的信息。

FSDataSet 还包含删除数据块的方法：unfinalize() 方法和 invalidate() 方法，用于删除复制不成功的数据块以及已经提交的数据块。invalidate() 方法通过线程池实现异步删除。

### Datanode 流式接口的实现

数据节点通过 DataStorage 和 FSDataSet 将数据块的存储抽象为对象上的服务，流式接口就是建立在这个服务之上。HDFS 是通过基于 TCP 流的方式实现数据访问接口，实现文件的读写。

数据节点在启动时会调用 Datanode.startDatanode() 方法，其中会在 Datanode 中创建 serverSocket 对象并绑定到监听地址的监听端口上，然后创建线程组和 DataXceiverServer 服务器对象并将 serverSocket 对象以参数传入。

然后会创建线程组和 DataXceiverServer 服务器，并将线程组的线程设置为守护线程。DataXceiverServer 类是 Datanode 的辅助类，它最主要是用来实现客户端或其他 Datanode 与当前节点通信，接收/发送数据块由 DataXceiver 对象处理。DataXceiverServer 有一个标志位 shouldrun，DataXceiverServer 中主要有两个方法，一个是 run() 方法，一个是 kill() 方法。其中 run() 方法，方法内部通过 while (shouldrun) 实现了 accept 循环，accept 会阻塞等待客户端的连接。kill() 方法用于关闭监听的 socket，首先将 shouldrun 标志位置为 false，然后关闭 socket 并通过循环关闭已经打开的被 DataXceiver 对象使用的 socket。当有请求时会创建一个新的线程，即 DataXceiver 对象。DataXceiverServer 是为一客户一线程的方式。DataXceiverServer 只处理客户端的连接请求，对于实际的请求处理和数据交换由 DataXceiver 对象处理，DataXceiver 对象拥有自己独立的线程，该 DataXceiver 对象和其拥有的线程只处理一个客户端请求。

DataXceiver 实现了 Runnable 接口，在 run() 方法中首先创建输入流，然后检查版本号，再检查是否超出数据节点的能力，然后读入请求码，通过 switch 根据请求码调用响应的方法（结合读请求帧和写请求帧）。比如请求帧中的操作码为 81，则为读请求，调用 DataXceiver.readBlock() 方法。DataXceiver 中还有 copyBlock() 方法与 replaceBlock() 方法。

### HDFS 写入过程的几种可能？
1. Client 崩溃
2. Datanode 故障
3. Namenode 故障

### HDFS 写入过程中客户端崩溃怎么处理（租约恢复）？

租约恢复：在 client 可以写一个 HDFS 文件之前，它必须维护一个租约(lease)，它本质上是一个锁。这确保了 single-write 语义，client 必须要预定的时间间隔内对租约进行 renew 才能保持写的操作，如果这个租约没有被 renew 或者拿着这个租约的 client 死了，租约就会过期，如果这发生了，HDFS 将会代表 client 关闭这个文件并且释放租约，这样其他的 client 就能够写这个文件了，这个过程被称为租约恢复。

客户端崩溃时，便不可以周期性的更换租约，此时 Namenode 便可以感知到。当数据写入过程中，客户端异常退出时，同一数据块的不同副本可能存在不一致的状态，选择某一个副本作为主数据节点，协调其他数据节点，将该数据块恢复到它们中的最小长度。数据块恢复配合租约恢复时 HDFS 中故障恢复的重要机制。

lease recovery 算法：
1. Namenode 查找 lease 信息
2. 对于该客户端 lease 中的每个文件 f，令 b 为 f 的最后一个 block，作如下操作：
 1. 获取 b 所在的 Datanode 列表
 2. 令其中一个 Datanode 作为 primaryDatanode p
 3. p 从 Namenode 获取最新的时间戳
 4. p 从每个 Datanode 获取 block 信息
 5. p 集散最小的 block 长度
 6. p 计算最小的 block 长度和最新的时间戳来更新具有有效时间戳的 Datanode
 7. p 通知 Namenode 更新结果
 8. Namenode 更新 BlockInfo
 9. Namenode 从 lease 中删除 f，如果此时该 lease 中所有文件都已被删除，将删除该 lease
 10. Namenode 提交修改的 editLog
 11. 当客户端恢复后，重新与 Namenode 通信，此时 Namenode 租约已删除，客户端会以 append 的方式继续写入过程

### HDFS 写入过程 Datanode 出错如何处理（具体过程）？

以客户端写入过程中出错，客户端主动发起数据块恢复为例。

当数据节点出现故障后，客户端会调用 recoverBlock() 方法进行数据块恢复。该方法会通过与所有参与到该写入过程中的正常节点中选取一个节点作为主节点。主节点需要获取所有各个数据节点上的信息便于进行数据块恢复。
1. 首先主节点循环创建与其他数据节点的 InterDatanodeProtocol 实例，并调用 startBlockRecovery() 方法获取数据块的恢复信息，因为是数据块恢复节点，必须要将数据节点上对于此数据块操作的线程中断，避免恢复时受到这些线程的影响；同时有可能处于数据块恢复状态的数据块的数据文件和校验文件不一致，startBlockRecovery() 在返回数据块信息时先对数据块进行一次校验。当主节点获取到参与了写操作的所有正常节点的数据块信息后，计算得到所有的数据节点列表和需要恢复到的数据块长度（取所有数据节点中相应数据块的最小值，这种情况是在 client 故障时的处理策略）；同步具体过程如下：
2. 向 Namenode 申请一个新的版本号（根据 Namenode 中的租约信息获得），更新所有正常状态的数据块版本号，以避免故障的数据节点恢复后上报过时的数据块，将其删除
3. 根据获得到版本号以及数据块长度构建新的数据块信息，然后通过 InterDatanodeProtocol.syncBlock() 方法与其他节点同步数据块
4. 同步向 Namenode 上报这次恢复的结果
5. 最后 recoverBlock 会返回一个 locatedBlock 对象，根据其中的 locs 变量重新建立管道继续写入数据
6. 数据块写完之后，blockReceive 上报数据块后，无论是否发生过故障，Namenode 都会检查该文件当前拥有的副本数，通过循环检查文件拥有的所有数据块，若不满足会执行数据块的复制，将其加入到 neededReplications 中（复制过程见数据块的管理）。Namenode 发现数据块的副本数小于目标值时，名字节点利用 DatanodeCommand 向一个拥有该数据块的数据节点发送 transfer 命令，将数据块复制到其他目标节点。这里目标节点可以有多个，也是建立管道通过 blockSender 往管道里发送数据。

### HDFS 中的 distcp 和 fastcp？

DistCp（Distributed Copy）是用于大规模集群内部或者集群之间的高性能拷贝工具。它使用 Map/Reduce 实现文件分发、错误处理和恢复，以及报告生成。它把文件和目录的列表作为 map 任务的输入，每个任务会完成源列表中部分文件的拷贝。

DistCp 第一版使用了 MapReduce 并发拷贝数据，它将整个数据拷贝过程转化为一个 map-only job 以加快拷贝速度。由于 DistCp 本质上是一个 MapReduce 作业，它需要保证文件中各个 block 的有序性，因此它的最小数据切分粒度是文件，也就是说，一个文件不能被切分成不同部分让多个任务并行拷贝，最小只能做到一个文件交给一个任务。

DistCp2 针对 DistCp1 在易用性和性能等方面的不足，提出了一系列改进点，包括通过去掉不必要的检查缩短了目录扫描时间、动态分配各个 Map Task 数据量、可对拷贝限速避免占用过多网络流量、支持 HSFTP 等。尤其值得一说的是动态分配 Map Task 处理数据量。DistCp1 的实现跟我们平时写的大部分 MapReduce 程序一样，每个 Map Task 的待处理数据量在作业开始运行前已经静态分配好了，这就出现了我们经常看到的拖后腿的现象：由于一个 Map Task 分配的数据量过多，运行非常缓慢，所有 Reduce Task 都在等待这个 Map Task 运行完成。而对于 DistCp 而言，该现象更加常见，因为最小的数据划分单位是文件，文件有大有小，分到大文件的 Map Task 将运行得非常慢。DistCp2 通过动态分配 Map Task 数据量决绝了该问题，它实现了一个 DynamicInputFormat，该 InputFormat 将待拷贝的目录文件分解成很多的 chunk，其中每个 chunk 的信息（位置，文件名等）写到一个以 ".chunkK" （K 是一个数字）结尾的 HDFS 文件中，这样，每个文件可看作一份“任务”，“任务”数目要远大于启动的 Map Task 数目，运行块的 Map Task 能够多领取一些“任务”，而运行慢的则领取少一些，进而提高数据拷贝速度。尽管 DistCp2 中 Map Task 拷贝数据最小单位仍是文件，但相比于 DistCp1，则要高效得多，尤其是在文件数据庞大，且大小差距较大的情况下。

FastCp 采用硬链接的方式，比较适合在联邦 Namenode 中 Namenode 之间的数据拷贝

### 简述联邦 HDFS

是 Namenode 水平扩展方案，该方案允许 HDFS 创建多个 namespace 以提高集群的扩展性和隔离性。联邦 HDFS 允许每个 Namenode 管理文件系统命名空间的一部分。每个 Namenode 维护一个命名空间，不同 Namenode 之间的命名空间互相独立。数据块池不再切分，因此每个 Datanode 需要注册到每个 Namenode。

HDFS 的底层存储是可以水平扩展的（底层存储是指 Datanode，当集群存储空间不够时，可简单地添加机器以进行水平扩展），但 namespace 不可以。当前地 namespace 只能存放在单个 Namenode 上，而 Namenode 在内存中存储了整个分布式文件系统中的元数据信息，这限制了集群中的数据块、文件和目录的数目。
1. 多个 Namenode 共用一个集群里 Datanode 上的存储资源，每个 Namenode 都可以单独堆外提供服务
2. 每个 Namenode 都会定义一个存储池，有单独的 id，每个 Datanode 都为所有存储池提供存储
3. Datanode 会按照存储池 id 向其队形的 Namenode 汇报块信息，同时，Datanode 会向所有 Namenode 汇报本地存储可用资源情况
4. 如果需要在客户端方便地访问若干个 Namenode 上的资源，可以使用客户端挂在表，把不同的目录映射到不同的 Namenode，但 Namenode 上必须存在相应的目录

由于使用多个命名空间，对于划分和管理这些命名空间，采用客户端挂载表的形式显示。客户端访问时通过该表会找到所属的命名空间。

一个 block pool 由属于同一个 namespace 的数据块组成，每个 Datanode 可能会存储集群中所有 block pool 的数据块。每个 block pool 内部自治，也就是说各自管理各自的 block，不会与其他 block pool 交流。一个 Namenode 挂掉了，不会影响其他 Namenode。某个 Namenode 上的 namespace 和它对应的 block pool 一起被称为 namespace volume。它是管理的基本单位。当一个 namenode/namespace 被删除后，其所有 Datanode 上对应的 block pool 也会被删除。当集群升级时，每个 namespace volume 作为一个基本单元进行升级。

### Hadoop 中输入切片 inputSplit ？

InputSplit 是指分片，在 MapReduce 的作业中，作为 map task 最小输入单位。分片是基于文件基础上出来的而来的概念，通俗的理解一个文件可以切分为多少个片段，每个片段包括了 <文件名，开始位置，长度，位于哪些主机> 等信息。map task 的数量由输入文件总大小和分片大小确定的；hadoop2.2 版本 hdfs 的数据块默认是 128M。若一个文件大于 128M，通过将大文件分解得到若干个数据块；若一个文件小于 128M，则按它的实际大小组块存储；

因此可以解释为什么 hdfs 喜欢海量的大文件，而不喜欢海量的小文件：
1. 海量的小文件需要 namenode 存储较多的元数据信息记录块的位置（假如一个 64M 的数据块（大文件分解的块）需要 1k 的元数据信息，那么 1M 的数据块（小文件的块）仍需要 1k 的元数据信息）
2. HDFS就是为流式访问大文件而设计的，如果访问大量小文件，需要不断的从一个 datanode 跳到另一个 datanode，严重影响性能。

hdfs 的一个数据块一定属于一个文件；

这里又有个问题：为什么 map task 分片大小最好和 hdfs 设置的块大小一致呢？

我们综合考虑两点：
1. map task 的个数 = 输入文件总大小（totalSize）/分片尺寸(splitSize)。也就是说分片尺寸越大，map task 的个数就越少 => 系统执行的开销越小，系统管理分片的开销越小。
2. 网络传输开销，如果分片太大以至于一个分片要跨越多个 HDFS 块，则一个 map 任务必须要由多个块通过网络传输，所以分片大小的上限是 HDFS 块的大小。所以，map 任务时的分片大小设置为 HDFS 块的大小是最佳选择。

输入切片抽象为 InputSplit，包含一个以字节为单位的长度和一组存储位置，用于 MapReduce 系统，将 map 任务尽量放在切片附近。切片大小用来排序，优先处理最大的切片。切片不需要直接处理，而是 InputFormat 创建。客户端通过 getSplits() 计算切片，Map 任务将切片传给 InputFormat 的 getRecordReader，RecordReader 将记录转化为 kv 对传给 map 任务。

在 InputFormat.getInputSplit() 中计算切片信息的过程为：
1. 通过 listStatus() 获取输入文件列表 files，其中会遍历输入目录的子目录，并过滤掉部分文件，如文件_SUCCESS
2. 获取所有的文件大小 totalSize
3. goalSize = totalSize / numMaps，numMaps 是用户指定的 map 数量
4. files 中取出一个文件 file
5. 计算 splitSize。splitSize = max(minSplitSize, min(file.blockSize, goalSize))，其中 minSplitSize 是允许的最小切片大小，默认为 1B
6. 后面根据 splitSize 大小将 file 切片。在切片的时候，如果剩余的大小不大于 splitSize * 1.1，且大于 0B 的时候，会将该区域整个作为一个切片。这样做是为了放置一个 mapper 处理的数据太小
7. 将 file 的切片加入到 splits 中
8. 返回步骤 4，知道将 files 遍历完
9. 结束，返回 splits

### 如何避免切片？

1 将切片的最小值设置成大于文件的大小
2. 使用 FileInputFormat 的具体子类，重写 isSplitable() 方法，把返回值设置成 FALSE

### HDFS Namenode 的 HA 的实现？

HA 的 Namenode 主要分为共享 editLog 机制和 ZKFC 对 Namenode 状态的控制。
1. 集群中存在多个 Namenode，这些 Namenode 都有状态，处于 active 或者 standby 状态
2. 各个 Namenode 之间通过共享文件系统存储编辑日志文件。active master 将信息写入共享文件系统，而 standby master 则读取该信息以保持与 active master 的同步，从而减少切换时间
3. Datanode 同时需要向各个 Namenode 发送数据块处理报告
4. 每一个 Namenode 运行着一个轻量级的故障转移控制器 ZKFC。用于监视和控制 Namenode 进程。基于 Zookeeper 实现的切换控制器 ZKFC 进程，主要由两个核心组件构成：ActiveStandbyElector 和 HealthMonitor，其中，ActiveStandbyElector 负责与 zookeeper 集群交互，通过尝试获取全局锁，以判断所管理的 master 进入 active 还是 standby 状态；HealthMonitor 负责监控各个活动 master 的状态，以根据它们状态进行状态切换。HealthMonitor 初始化完成之后会启动内部的线程来定时调用对应 Namenode 的 HAServiceProtocol RPC 接口的方法，对 Namenode 的健康状态进行检测。如果检测到 Namenode 的健康状态发生变化，会回调 ZKFailoverController 注册的相应的方法。如果 ZKFailoverController 判断需要进行主备切换，会首先使用 ActiveStandbyElector 来进行自动的主备选举。ActiveStandbyElector 在主备选举完成后，会回调 ZKFailoverController 的相应方法来通知当前的 Namenode 称为主 Namenode 或备 Namenode。ZKFailoverController 调用对应 Namenode 的 HAServiceProtocol RPC 接口的方法将 Namenode 转换为 active 状态或 standby 状态。
5. Hadoop 公共库对外提供了两种 fencing 实现，分别是 sshfence 和 shellfence（缺省实现），其中 sshfence 是指通过 ssh 登录目标 master 节点上，使用命令 kill 将进程杀死；shellfence 执行自定义脚本。

### Hadoop 如何实现全局排序？

1. 设置一个分区。当文件较大时效率较低
2. 首先创建一系列排好序的文件；其次，串联这些文件（类似于归并排序）；最后得到一个全局有序的文件。

主要思路是使用一个 partitioner 来描述全局排序的输出。比方说我们有 1000 个 1~10000 的数据，跑 10 个 reduce 任务，如果我们进行 partition 的时候，能够将在 1~1000 中的数据分配到第一个 reduce 中，1001~2000 的数据分配到第二个 reduce 中，以此类推。即第 n 个 reduce 所分配到的数据全部大于第 n-1 个 reduce 中的数据。这样，每个 reduce 出来的都是有序的了，我们只要 cat 所有的输出文件，变成一个大的文件，就都是有序的了。

基本思路就是这样，但是现在有一个问题，就是数据的区间如何划分，在数据量大，还不清楚数据分布的情况下。一个比较简单的方法就是采样，通过对 key 空间进行采样我们就可以较为均匀的划分数据集。Hadoop 有自带的采样工具。

利用 Hadoop 分而治之的计算模型，可以参照快速排序的思想。在这里我们先简单回忆一下快速排序。快速排序基本步骤就是需要在所有数据中选取一个支点，然后将大于这个支点的放在一边，小于这个支点的放在另一边。

设想如果我们有 N 个支点（这里可以称为标尺），就可以把所有数据分成 N + 1 个 part，将这 N + 1 个 part 丢给 reduce，由 hadoop 自动排序，最后输出 N + 1 个内部有序的文件，再将这 N + 1 个文件首尾相连合并成一个文件。
1. 对待排序数据进行抽样
2. 对抽样数据进行排序，产生标尺
3. Map 对输入的每条数据计算其处于哪两个标尺之间；将数据发给对应区间 ID 的 reduce
4. Reduce 将获得数据直接输出

这里还有一点小问题需要处理：如何将数据发给一个指定 ID 的 reduce？Hadoop 提供了多种分区算法，这些算法根据 map 输出的数据的 key 来确定此数据应该发送给哪个 reduce。因此，如果需要将数据发给某个 reduce，只要在输出数据的同时，提供一个 key，数据该去哪就去哪了。

### HDFS 什么时候会出现副本数量多余设定值的情况？

过量副本块的意思通俗解释就是集群中有 A 副本 3 个，满足标准的 3 副本策略，但是此时发生了某种场景后，A 副本块突然变为 5 个了，为了达到副本块的标准系数 3 个，系统就会进行多余 2 块副本的清除动作。有哪些潜在的原因或条件会触发多余副本块的发生呢？
* ReCommission 节点重新上线。这类操作是运维操作引起的。节点下线操作会导致大量此节点的 block 块在集群中大量拷贝，一旦此节点取消下线，之前已拷贝的大量块必然会成为多余的副本块
* 人为重新设置 block replication 副本数。还是以 A 副本举例，A 副本当前满足标准副本数 3 个，此时用户张三通过使用 hdfs 的 API 方法 setReplication 人为设置副本数为 1。此时也会造成 A 副本数多余 2 个的情况，即使说 HDFS 中的副本标准系数还是 3 个
* 新添加的 block 块记录在系统中被丢失。这种可能相对于前 2 种 case 的情况，是内部因素造成。这些新添加的丢失的 block 块记录会在 BlockManager 进行再次扫描检测，防止出现过量副本的现象
* （此情况一般不会出现）名字节点启动时，会进入安全模式，数据节点上报数据块信息，若此时上报的数据块小于设置的阈值，Namenode 会复制出足够的数据块。有可能原本数据块充足，只是网络或者其他情况，导致集群中数据块多余

多余副本块的处理分为两个子过程：
* 多余副本块的选出
* 选出的多余副本块的处理（由名字节点在多个副本中选择得到），有两个原则：
    * 数据块副本的放置规则
    * 尽量删除剩余空间小的节点

### HDFS 如何添加和撤销数据节点？

在 HDFS 中提供了 dfs.hosts（又称为 include 文件）文件和 dfs.excluede 文件，对连接到 Namenode 的数据节点进行管理。include 和 exclude 保存在 FSNameSystem 中的 hostsReader 中。

Include 文件：对连接到 Namenode 的数据节点进行管理，指定了可以连接到 Namenode 的数据节点列表。

Excluede 文件：指定不能连接到 Namenode 的数据节点列表

添加数据节点：需要在 Include 中添加相应的记录，并通过 dfsadmin 工具的 refreshnodes 命令，刷新名字节点信息，然后启动数据节点，启动时会执行握手，注册，上报相应的行为。

撤销数据节点：在 Excluede 文件中添加将要撤销的节点，然后执行 refreshnodes 命令，名字节点就会开始撤销 Datanode，被撤销的节点的数据块会被复制到集群的其他节点，这个过程中数据节点处于正在撤销的状态（可以在 DatanodeDescriptor 中查询这个状态），数据复制完成后才会转移到已撤销状态，并在 include 中删除相应的记录，就可以关闭相应的数据节点

### 简述 mapreduce 的工作机制，以及 mapreduce1 与 mapreduce2 的区别？

### MapReduce 之间如何选择压缩格式？

对于 map 与 reduce 的中间数据的压缩，通常选用 snappy 压缩，是压缩速率与低 cpu 开销的结合；而对于 reduce 输出的压缩通常使用 bzip2，尽可能压缩文件。bzip2 支持块级别的压缩，会按照块的边界进行压缩。

### MapReduce 的计数器？

Hadoop 为每个作业维护了若干内置计数器，包括两大类：任务计数器和作业计数器。

任务计数器主要用于采集任务的相关信息，由与其关联的任务维护，每个作业的所有任务结果会被聚集起来，比如每个 map 统计本身输入记录的总数，并在一个作业的所有 map 上进行聚集，统计所有的 map 输入记录的总数等。

作业计数器有 applicationMaster 维护。比如统计失败的 map 数量或者 reduce 数量等。

同时用户也可以定义计数器。

### Yarn 中 ApplicationMaster 故障后如何处理？

ApplicationMaster 向 ResourceManager 发送周期性的心跳。当 ResourceManager 发现 ApplicationMaster 故障时，会在一个新的容器（由节点管理器管理）开始一个新的 ApplicationMaster 实例，新的实例可以恢复故障任务的状态，使其不必重复运行，默认是不可以恢复，可设置。客户端通过心跳周期性地向 ApplicationMaster 获取进度轮询，因此客户端会重新定位实例位置。

客户端定位 ApplicationMaster 地过程为：在作业初始阶段，客户端会向 ResourceManager 询问并缓存 ApplicationMaster 的位置，使其每次向 ApplicationMaster 查询时不需要重载 ResourceManager。但是当 ApplicationMaster 运行失败，客户端不能获得进度状态时，会重新向 ResourceManager 询问。

节点管理器运行失败：节点管理器会停止向 ResourceManager 发送心跳，并被移出可用节点管理器池。

对于 ResourceManager ，可以通过 zookeeper 实现 HA，避免一个 ResourceManager 出现单点故障，其脑裂问题是由 zookeeper 的 ACL 来实现的。Yarn 的单点故障指的是 ResourceManager 单点问题，ResourceManager 负责整个系统的资源管理和调度，内部维护了各个应用程序的 ApplicationMaster 信息、nodeManager 信息、资源使用信息等。考虑到这些信息绝大多数可以动态重构，因此解决 Yarn 单点故障要比 HDFS 单点容易得多。与 HDFS 类似，Yarn 的单点故障仍采用主备切换的方式完成，不同的是，备节点不会同步主节点的信息，而是在切换之后，才从共享存储系统读取所需的信息。之所以这样，是因为 Yarn ResourceManager 内部保存的信息非常少，大部分可以重构，且这些信息是动态变化的，很快会变旧。

### 浅谈 Yarn RM 的总体架构

ResourceManager 主要由以下几个部分组成：
1. 用户交互：Yarn 分别针对普通用户、管理员、Web 提供了三种对外服务，分别对应于 ClientRMService、AdminService、WebApp
2. NM 管理：主要包括，监控 Namenode 的死活、接受 nodeManager 的请求、维护正常节点列表和异常节点列表。具体如下：
    * NMLivelinessMonitor 监控 NM 是否活着，如果一个 nodeManager 在一定时间（默认为 10min）内未汇报心跳信息，则认为它死掉了，会将其从集群中移除
    * nodeListManager 维护正常节点和异常节点列表，管理 exclue（类似于黑名单）和 include（类似于白名单）节点列表，这两个列表均是在配置文件中设置的，可以动态加载。
    * ResourceTackerService 处理来自 nodeManager 的请求，主要包括两种请求：注册和心跳，其中，注册是 nodeManager 启动时发生的行为，请求包中包含节点 ID、可用的资源上限等信息，而心跳是周期性行为，包含各个 Container 运行状态、运行的 Application 列表、节点健康状况（可通过一个脚本设置），而 ResourceTrackerService 则为 NM 返回待释放的 Container 列表、Application 列表等。
3. AM 管理，即对 ApplicationManager 的管理（有三部分组成）：主要包括监控 ApplicationMaster 的死活、接受 AM 的请求、与 nodeManager 通信启动 AM，具体如下：

    AMLivelinessMonitor 监控 AM 是否活着，如果一个 AM 在一定时间（默认 10min）内未汇报心跳信息，则任务它死掉了，它上面所有正在运行的 Container 将被认为死亡，AM 本身会被重新分配到另外一个节点上（用户可指定每个 AM 的尝试次数，默认是 1 次）执行

    AplicationMasterLauncher 与 nodeManager 通信，要求它为某个应用程序启动 ApplicationMaster。

    ApplicationMasterService 处理来自 AM 的请求，主要包括两种请求：注册和心跳，其中，注册是 AM 启动时发生的行为，包括请求包中包含所在节点、RPC 端口号和 tracking URL 等信息，而心跳是周期性行为，包含请求资源的类型描述、待释放的 Container 列表等，而 AMS 则为之返回新分配的 Container、失败的 Container 等信息。

4. 资源分配：ResourceScheduler 是资源调度器，它按照一定的约束条件（比如队列容量限制等）将集群中的资源分配给各个应用程序，当前主要考虑内存资源，在 3.0 版本中将会考虑 CPU。ResourceSecheduler 是一个插拔式模块，默认是 FIFO 实现，Yarn 还提供了 Fair Scheduler 和 Capacity Scheduler 两个多租户调度器

5. Application 管理：

    ApplicationACLsManager 管理应用程序访问权限，包含两部分权限：查看和修改，查看主要指查看应用程序基本信息，而修改则主要修改应用程序优先级、杀死应用程序等。

    RMAppManager 管理应用程序的启动和关闭。

    ContainerAllocationExpireYARN 不允许 AM 获得 Container 后长时间不对其进行使用，因为这会降低整个集群的利用率。当 AM 收到 RM 新分配的一个 Container 后，必须在一定的时间（默认是 10min）内在对应的 NM 上启动该 Container，否则，RM 会回收该 Container。

6. 安全管理

### Hadoop Yarn 常见问题以及解决方案

1. 默认情况下，各个节点的负载不平衡（任务数目不同），有的节点很多任务在跑，有的没有任务，怎样让各个节点在任务数目上尽可能均衡呢？

默认情况下，资源调度器处于批处理调度模式下，即一个心跳会尽可能多的分配任务，这样，优先发送心跳过来的节点将会把任务领光（前提：任务数目远小于集群可以同时运行的任务数量），为了避免这种情况发生，可以按照以下说明配置参数：
* 如果采用的是 Fair Scheduler，可在 yarn-site.xml 中，将参数 yarn.scheduler.fair.max.assign 设置为 1（默认是 -1）
* 如果采用的是 Capacity Scheduler（默认调度器），则不能配置，目前该调度器不带负载均衡之类的功能

当然，从 Hadoop 集群利用率角度来看，该问题不算问题，因为一般情况下，用户任务数目远远大于集群的并发处理能力的，也就是说，通常情况下，集群时刻处于忙碌状态，没有节点一直空闲着。

2. 某个节点上任务数目太多，资源利用率太高，怎么控制一个节点上的任务数目？

一个节点上运行的任务数目主要由两个因素决定的，一个是 nodeManager 可使用的资源总量，一个是单个任务的资源需求量；比如一个 nodeManager 上可用资源为 8G 内存、8 CPU，单个任务资源需求量为 1G 内存、1CPU，则该节点最多运行 8 个任务。

nodeManager 上可用资源是由管理员在配置文件 yarn.site.xml 中配置的，相关参数如下：
* yarn.nodemanager.resource.memory-mb：总的可用物理内存量，默认是 8096
* yarn.nodemanager.resource.cpu-vcores：总的可用 CPU 数目，默认是 8

对于 MapReduce 而言，每个作业的任务资源量可通过以下参数设置：
* mapreduce.map.memory.mb：物理内存量，默认是 1024
* mapreduce.map.cpu.vcores：CPU 数目，默认是 1

默认情况，各个调度器只会对内存资源进行调度，不会考虑 CPU 资源，你需要在调度器配置文件中进行相关配置

3. 用户给任务设置的内存量为 1000MB，为何最终分配的内存却是 1024MB？

为了易于管理资源和调度资源，Hadoop Yarn 内置了资源规整化算法，它规定了最小可申请资源量、最大可申请资源量和资源规整化因子，如果应用程序申请的资源量小于最小可申请资源量，则 Yarn 会将其大小改为最小可申请量，也就是说，应用程序获得资源不会小于自己申请的资源，但也不一定相等；如果应用程序申请的资源量大于最大可申请资源量，则会抛出异常，无法申请成功；规整化因子是用来规整化应用程序资源的，应用程序申请的资源如果不是该因子的整数倍，则将被修改为最小的整数倍对应的值。

### 浅谈 Hadoop Yarn 内存和 CPU 的资源调度（管理）和资源隔离机制？

资源调度和资源隔离式 Yarn 作为一个资源管理系统，最重要和最基础的两个功能。资源调度由 ResourceManager 完成，而资源隔离由各个 nodeManager 实现。

Hadoop Yarn 同时支持内存和 CPU 两种资源的调度（默认只支持内存，如果想进一步调度 CPU，需要自己进行一些配置）。

在 YARN 中，资源管理由 ResourceManager 和 nodeManager 共同完成，其中，ResourceManager 中的调度器负责资源的分配，而 nodeManager 则负责资源的供给和隔离。ResourceManage r将某个 nodeManager 上资源分配给任务（这就是所谓的“资源调度”）后，nodeManager 需按照要求为任务提供相应的资源，甚至保证这些资源应具有独占性，为任务运行提供基础的保证，这就是所谓的资源隔离。 

Yarn 的资源管理器实际上是一个事件处理器，它需要处理来自外部的 6 中 SchedulerEvent 类型的事件，并根据事件的具体含义进行相应的处理。这 6 种事件含义如下：
1. NODE_REMOVED，表示集群中被移除一个计算节点（可能是节点故障或者管理员主动移除），资源调度器收到该事件时需要从可分配资源总量中移除相应的资源量
2. NODE_ADDED，表示集群中增加了一个计算节点，资源调度器收到该事件时需要将新增的资源量添加到可分配资源总量中
3. APPLICATION_ADDED，表示 ResourceManager 收到一个新的 Application。通常而言，资源管理器需要为每个 application 维护一个独立的数据结构，以便于统一管理和资源分配。资源管理器需将该 application 添加到相应的数据结构中。
4. APPLICATION_REMOVED，表示一个 application 运行结束（可能成功或者失败），资源管理器需将该 Application 从相应的数据结构中清除
5. CONTAINER_EXPIRED，当资源调度器将一个 Container 分配给某个 ApplicationMaster 后，如果该 ApplicationMaster 在一定时间间隔内没有使用该 Container，则资源管理器会对该 Container 进行再分配
6. NODE_UPDATE，nodeManager 通过心跳机制向 ResourceManager 汇报各个 Container 运行情况，会触发一个 NODE_UPDATE 事件，由于此时可能有新的 Container 得到释放，因此该事件会触发资源分配，也就是说，该事件是 6 个事件中最重要的事件，它会触发资源调度器最核心的资源分配机制。

Yarn 对内存资源和 CPU 资源采用了不同的资源隔离方案：

对于内存资源，对于 Yarn 而言，目前所做的工作是监控每个任务的进程树，如果每个任务的进程树使用的总物理内存或者总虚拟内存量超过了预先设置值，则依次发送 TERM 和 KILL 两个信号将进程树杀死。Yarn 并没有显式地对内存资源进行强制隔离，以免再产生内存抖动。

为了能够更灵活地控制内存使用量，Yarn 采用了进程监控的方案控制内存使用，即每个 nodeManager 会启动一个额外监控线程监控每个 Container 内存资源使用量，一旦发现它超过了约定的资源量，则会将其杀死。采用这种机制的另一个原因是 Java 中创建子进程采用了 fork() + exec() 的方案，子进程启动瞬间，它使用的内存量与父进程一致，从外面看来，一个进程使用内存量可能瞬间翻倍，然后又降下来，采用线程监控的方法可防止这种情况下导致 swap 操作。

对于 CPU 资源，则采用了 cgroups 进行资源隔离。

CPU 被划分成虚拟 CPU（CPU virtual core），这里的虚拟 CPU 是指 Yarn 自己引入的概念，初衷是，考录到不同节点的 CPU 性能可能不同，每个 CPU 具有的计算能力也是不一样的，比如某个物理 CPU 的计算能力可能是另外一个物理 CPU 的两倍，这时候，你可以通过为第一个物理 CPU 多配置几个虚拟 CPU 弥补这种差异。用户提交作业时，可以指定每个任务需要的虚拟 CPU 个数。

默认情况下，nodeManager 不会对 CPU 资源进行任何隔离，你可以通过启用 cgroups 让你支持 CPU 隔离。
1. CPU 资源按照百分比进行使用和隔离
2. 限制每个 Container 的 CPU 资源使用上限。上一种 CPU 隔离方式能够保证每个 Container 的 CPU 使用下限，大部分情况下，可能拿到比自己期望的多得多的 CPU 资源；而这种隔离则不同，它会严格限制 CPU 使用上限，比如你希望使用 2 个 CPU，则会限制你只能使用 2 个，不能多用。即使机器上仍然有大量空闲的 CPU 资源，也不会允许你使用。

### 说一下 Yarn 中 Appmaster 向 ResourceManager 申请资源的过程？

以 Hadoop 任务为例：
1. 当 ApplicationMaster 获得任务的切片信息后，会创建相应数量的 map 任务和 reduce 任务。这些任务会被封装成 ResourceRequest 列表，其中每个 ResourceRequest 代表一个资源请求单元。
2. AppMaster 向 RM 申请资源时会向 RM 发送这个 ResourceRequest 列表。RM 会返回分配到的资源描述 Container，ResourceRequest 在实现上就是一个可序列化反序列化的 Java 对象，包含一些申请的资源信息：是否资源本地松弛、资源优先级、资源量等。
3. AppMaster 发送请求之后，RM 不会立即返回给 AppMaster，所分配的资源在 AppMaster 心跳时自动拉取。一旦资源分配之后，AppMaster 则会在 RM 获取表示资源的 Container。Container 实际也是一个 Java 对象，包含分配的资源信息：资源节点信息、资源量等。每个 Container 运行一个任务。
4. AppMaster 获得 Container 后会将其与任务信息封装为一个 ContainerLounchContext 对象。
5. ContainerLounchContext 对象与 Container 信息再次封装为 startContainerRequest 对象，AppMaster 向 nodeManager 发送 startContainerRequest 对象。每个 StartContainerRequest 对应一个 Container 和任务。

本地松弛：当一个节点出现空闲资源时，调度器按照调度策略应该将该资源分配给 job1，但是 job1 没有满足 locality 的任务，考虑到性能问题，调度器暂时跳过该作业，而将空闲资源分配给其他有 locality 任务的作业，而后集群出现空闲资源时，job1 将一直被跳过，直到它有一个满足 locality 的任务，或者达到了管理员实现配置的最长跳过时间，这时候不得不将资源分配给 job1。从上面描述可知，ApplicationMaster 申请的 node1 上的资源，最终可能得到的是 node2 上的资源，这在某些应用场景下，是不允许如此操作的。

### 说一下 Hadoop Yarn 中的 Container 概念

Container 的一些基本概念和工作流程如下：
1. Container 是 Yarn 中资源的抽象，它封装了某个节点上一定量的资源（CPU 和内存两类资源）。它跟 Linux Container 没有任何关系，仅仅是 Yarn 提出的一个概念（从实现上看，可看作一个可序列化/反序列化的 Java 类）
2. Container 由 ApplicationMaster 向 ResourceManager 申请的，由 ResourceManager 中的资源调度器异步分配给 ApplicationMaster
3. Container 由 ApplicationMaster 向资源所在的 nodeManager 发起的，Container 运行时需提供内部执行的任务命令（可以使用任何命令，比如 Java、Python、C++ 进程启动命令均可）以及该命令执行所需的环境变量和外部资源（比如词典文件、可执行问及那、jar 包等）

另外，一个应用程序所需的 Container 分为两大类，如下：
1. 运行 ApplicationMaster 的 Container：这是由 ResourceManager（向内部的资源调度器）申请和启动的，用户提交应用程序时，可指定唯一的 ApplicationMaster 所需的资源
2. 运行各类任务的 Container：这是由 ApplicationMaster 向 ResourceManager 申请的，并由 ApplicationMaster 与 nodeManager 通信以启用之。

### 简述 mapreduce1 的不足？

1. JobTracker 是 Map-Reduce 的集中处理节点，存在单点故障
2. JobTracker 完成了太多的任务，造成了过多的资源消耗，当 Map-Reduce job 非常多的时候，会造成很大的内存开销，潜在地说，也增加了 JobTracker fail 的风险，这也是业界普遍总结出老 Hadoop 的 Map-Reduce 只能支持 4000 节点主机上限
3. 在 TaskTracker 端，以 Map/Reduce Task 的数目作为资源的表示过于简单，没有考虑到 CPU/内存的占用情况。如果两个大内存消耗的 task 被调度到了一块，很容易出现 OOM
4. 在 TaskTracker 端，把资源强制划分为 Map Task Slot 和 Reduce Task Slot。Slot 是对 CPU、MEM 等系统资源的抽象，每个 task 不一定使用 slot 的全部资源，造成浪费。如果当系统中只有 Map task 或者只有 Reduce task 的时候，由于 Map slot 与 Reduce slot 不能共享也会造成资源的浪费，也就是前面提过的集群资源利用的问题。在 Yarn 中任务可以申请到最小到最大范围内任意倍的最小值的内存资源。

### 简述 MapReduce 的 shuffle 机制？

Map 的输出作为 Reduce 的输入传给 Reduce 的过程称为 shuffle。

Map 端：每个 map 任务维护一个内存缓冲区。当 map 开始产生输出数据时，先将数据写入内存缓冲区，当内存缓冲区达到设置的阈值之后，会将缓冲区的数据溢出到本地磁盘，溢出的文件称为 spill 文件。在内存缓冲区的数据写入磁盘之前，会先根据 reduce 的数量对缓冲区的数据进行分区，在每个分区中对数据按键进行排序。如果有 combiner 函数，则会在排序后的输出上运行，使得 map 的输出结果更加紧凑。

每次内存缓冲区达到阈值溢出时，便会在磁盘创建一个 spill 文件，当最后一个 spill 文件写完之后，会有多个溢出文件，会对多个溢出文件进行合并，形成一个已经分区并排序的大文件。如果有 combiner，在合并多个 spill 文件时，可以减少磁盘 IO 量。

Reduce 端：Reduce 通过 HTTP 的方式从 map 获取数据，reduce 有少量的复制线程，可以并行地从 map 上复制数据。Reduce 可能需要从多个 map 任务中获取数据（通过 MRAppMaster 获取哪些节点有 map 输出），因此只要多个 map 中有一个完成，reduce 便可以从 map 复制数据。

如果 map 的输出数据比较小，会直接复制到内存；如果数据比较大，当达到内存缓冲区阈值时，则会溢出到磁盘，随着磁盘中溢出文件的增加会进行排序合并。最后一次的合并结果作为 reduce 的输入，最后一个合并不一定会合并成一个文件。有合并因子，默认是 10，我们可以自行设置每一趟合并需要合并的文件数。

对已经排序的输出数据的每个键调用 reduce 函数。此阶段的输出直接写入文件系统，一般是 HDFS。一般 reduce 节点也是数据节点，会将第一个副本写入本地磁盘。
![mapreduce-shuffle示意图](https://github.com/chinhucs/learn-by-asking/blob/master/img/mapreduce-shuffle.png)

### 简述 mapreduce 的 shuffle 机制存在哪些缺陷？

1. mr 的 shuffle，每个 map 可能会有多个 spill 文件，写入磁盘，会产生较多的磁盘 IO
2. 在数据量很小，但是 map 任务和 reduce 任务很多时，会产生很多网络 IO

### MR 速度较慢？

1. 自定义 partition 函数，使得 key 值较为均匀地分布在 reduce 上
2. Map 输出使用压缩
3. 使用 combiner 函数

### combiner() 函数何时被使用？

1. map 端内存缓冲区达到阈值溢出成 spill 文件时
2. 将多个 spill 文件合并成一个大的文件时

### reduce() 函数如何知道从哪台机器获取 map 输出？

通过 MRAppMaster 获取那些节点有 map 的输出。首先，MRAppMaster 负责任务的调度以及监控，当 map 执行结束后，MRAppMaster 会得知该 map 结束；其次，MRAppMaster 知道 map 与 reduce 任务之间的映射关系，reduce 中的一个线程会定期询问 MRAppMaster 以便获取 map 输出的位置。

### Hadoop 作业调优？

1. map 作业数量
2. reduce 作业数量
3. shuffle 参数调整
4. 中间值压缩，注意 shuffle 与 reduce 的输出的压缩方式不同
5. combiner

### 简述 Hadoop archive ？

Hadoop 不适合存储小文件。在 Namenode 中存储这些文件的元数据。当小文件过多占用大的 Namenode 堆内空间。存档文件可以大大降低 Namenode 守护节点的内存压力。Hadoop archive 是众多的小文件打包成一个 har 文件，允许对文件进行透明的访问，可以作为 mapreduce 的输入。

当多个文件被存档之后，会在存档文件中生成两个索引文件以及部分文件的集合。部分文件中包含已经链接在一起的大量原始文件的内容，我们可以通过索引文件找到包含在存档文件中的部分文件、它的起始点以及长度。

不足：
1. har 文件不可修改，要修改需要重新归档
2. har 文件是源文件的一个副本，需要与源文件大小相同的磁盘空间。虽然源文件可以删除
3. 虽然 har 可以减少小文件在 Namenode 中占的空间大小，但仍受限于 Namenode 的空间容量，可以使用联邦 Namenode
4. 虽然将多个小文件整理为 har 文件，但是作为 mapreduce 的输入，不是将多个小文件作为一个 split，在执行时每个源文件一个 split.

### 简述 Hadoop 对于小文件的处理方法？

在 Hadoop 中使用小文件的弊端：
1. 增加 map 开销，因为每个切片都要执行一次 map 任务，map 操作会造成额外的开销
2. MapReduce 处理数据的最佳速度就是和集群中的传输速度相同，而处理小文件将增加作业的寻址次数

解决方案：
1. 使用 SequenceFile 将这些小文件合并成一个大文件或多个大文件：将文件名作为键，文本内容作为值
2. 但是如果 HDFS 中已经存在了大批小文件，可以使用 CombinerFileInputFormat。CombinerFileInputFormat 把多个文件打包成一个文件以便每个 mapper 能够处理更多的数据
3. Hadoop archive，主要减少对 Namenode 的负载

### 简述 Hadoop 如何衡量两个节点之间的距离

在读取数据时，Namenode 返回的 Locs 里面的数据块会按照距离远近排序，主要是根据网络拓扑。由于利用两个节点之间的带宽作为距离的衡量标准很难实现，因此采用一个简单的方法，将整个网络拓扑看成一棵树，两个节点之间的距离等于两个节点距离其公共节点的距离之和。具体是根据以下场景，可用带宽依次递减：
1. 同一节点上的进程
2. 同一机架上的节点
3. 同一数据中心不同机架上的节点
4. 不同数据中心的节点

### HDFS 上的副本是如何放置的？

1. 第一个副本一般与客户端在同一节点（如果客户端在集群之外，则随机选择一个节点）
2. 第二个副本选择放在与第一个副本不同机架上的随机选择的另外一个机架上的节点
3. 第三个副本选择与第二个副本同一个机架上的不同节点
4. 其他副本放在随机选择的节点上

### HDFS 的一致性模型

当 HDFS 上新建一个文件后，它在文件系统的命名空间中立即可见。

当数据块正在写入时，写入的内容不能立即可见。当写入的数据超过一个数据块时，第一个数据块对新的 reader 就可见了。总之，正在写入的数据块对其他 reader 不可见。

### 简述 Sqoop

Sqoop 使得用户可以将关系型数据库中的数据导入到 Hadoop 中，用于进一步的处理。Sqoop 可以把数据让 MapReduce 使用，也可以让 Hive 使用，最后也可以将数据导入到原数据源。Sqoop 是通过一个 MapReduce 作业从数据库中导入整个表，这个作业从表中抽取一行行的记录然后将记录写入 HDFS 中。
1. Sqoop 会通过 JDBC 检查将要导入的表，检索出所有的列以及其数据类型，会被映射成 Java 的类型；Sqoop 的代码生成器使用这些类型创建相应的类
2. JDBC 的 ResultSet 接口提供了一个从查询结果中检索记录的游标。生成的类的实例会将 ResultSet 中的数据填充生成的类对象。每个对象一个记录
3. Sqoop 启动的 MapReduce 作业用到一个 InputFormat。为了获得更好的性能，查询会选择一个划分列，比如主键。将表划分为多个作业同时读取数据

Sqoop 工具 “import” 是用来从表中导入表数据到 Hadoop 的文件系统作为文本文件或二进制文件。可以利用 Sqoop 将数据直接在 Hive 中创建表并导入 Hive 中。对于大对象，Sqoop 将对象存储在 LobFile 格式的单独文件中，在导入一条记录时，所有正常字段会在一个文本文件中一起被物化，同时生成一个指向大对象的引用。

数据导出：从 HDFS 导入数据库
1. 首先确保数据库中存在一张可以接受数据的目标表，一般先建立该表，该表的字段顺序与要导出的数据的字段顺序一致
2. 虽然在数据导入是 Java 可以判断表中字段适合哪种 Java 类型，但是在导出时必须由用户确定哪些字段，建表时确定

导出功能的实现：
1. 会根据数据库连接字符串选择一个导出方法
2. Sqoop 会根据目标表的定义生成一个生成类，这个类会从文本文件中解析出记录，并将其插入表中
3. 启动一个 MapReduce 作业，从 HDFS 中读取源数据文件，使用生成的类解析出记录，并执行选定的导出方法（基于 JDBC 的方法会产生一批 insert 语句，每个语句向表中插入多条记录）