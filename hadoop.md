### 直接看知识点，未免感觉枯燥，通过提出一系列问题，然后去搜索、思考，然后得到解答，或许更有意思。

### 简述 HDFS 中的接口类型

客户端相关接口：ClientProtocol（客户端与名字节点）、ClientDataNodeProtocol（客户端与数据节点之间）

服务器端相关接口：DataNodeProtocol（数据节点与名字节点）、IntelDataNodeProtocol（数据节点之间）、NameNodeProtocol（名字节点与第二名字节点）

安全相关接口：

HDFS 不同角色之间的通信方式有三种：RPC、HTTP、Socket