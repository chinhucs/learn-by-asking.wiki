### 直接看知识点，未免感觉枯燥，通过提出一系列问题，然后去搜索、思考，然后得到解答，或许更有意思。

### 在 Hbase 中 master 的下线是否会引起 Hbase 完全宕机？

不会。因为 Hbase 的读请求不经过 hmaster，并且 region 的分裂由 regionserver 维护，因此当 hmaster 宕机之后，短暂时间内不会影响系统的读性能。