### 直接看知识点，未免感觉枯燥，通过提出一系列问题，然后去搜索、思考，然后得到解答，或许更有意思。

### 简述 Java 内存模型的 happen-before 原则

happens-before 口诀：如果两个操作之间具有 happens-before 关系，那么前一个操作的结果就会对后面一个操作可见。是 Java 内存模型种定义的两个操作之间的偏序关系。

常见的 happens-before 规则：
1. 程序顺序规则：一个线程中的每一个操作，happens-before 于该线程中的任意后序操作。（如果只有一个线程的操作，那么前一个操作的结果肯定会对后续的操作可见。
2. 锁规则：对一个锁的解锁，happens-before 于随后对这个锁的加锁。（这个最常见的就是 synchronized 方法和 synchronized 代码块）
3. volatile 变量规则：对一个 volatile 域的写，happens-before 于任意后续对这个 volatile 域的读。该规则再 ConcurrentHashMap 中读操作不需要加锁中有很好的体现。
4. 传递性：如果 A happens-before B，且 B happens-before C，那么 A happens-before C。
5. 线程启动规则：Thread 对象的 start() 方法 happens-before 此线程的每一个动作。
6. 线程终止规则：线程的所有操作都 happens-before 对此线程的终止检测，可以通过 Thread.join() 方法结束、Thread.isAlive() 的返回值等手段检测到线程已经终止执行。
7. 线程中断规则：对线程 interrupt() 方法的调用 happens-before 发生于被中断线程的代码检测到中断时事件的发生。

