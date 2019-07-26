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

### 简述 ThreadLocal 的实现原理

首先，在每个线程 Thread 内部有一个 ThreadLocal.ThreadLocalMap 类型的成员变量 threadLocals，ThreadLocalMap 是 ThreadLocal 的内部类。这个 threadLocals 就是用来存储实际的变量副本的，键值为当前 ThreadLocal 变量，value 为变量副本。

初始时，在 Thread 里面，threadLocals 为空，当通过 ThreadLocal 变量调用 get() 方法或者 set() 方法，就会对 Thread 类中的 threadLocals 进行初始化，并且以当前 ThreadLocal 变量为键值，以 ThreadLocal 要保存的副本变量为 value，存到 threadLocals。然后在当前线程里面，如果要使用副本变量，就可以通过 get() 方法在 threadLocals 里面查找。

最常见的 ThreadLocal 使用场景为：用来解决数据库连接、Session 管理等。

由于请求中的一个事务涉及多个 DAO 操作，而这些 DAO　中的　Connection 不能从连接池中获得，如果从连接池获得的话，两个 DAO 就用到了两个 Connection，这样的话是没有办法完成一个事务的。DAO 中的 Connection 如果是从 ThreadLocal 中获得 Connection 的话，那么这些 DAO 就会被纳入到同一个 Connection 之下。

### Java 中如何创建线程？

一般来讲，Java 创建线程有四种方式：

[Java 创建线程的四种方式](https://my.oschina.net/u/566591/blog/1576410)

1. 继承 Thread 类
* 继承 Thread 类
* 重写 run() 方法
* 直接调用 Thread.start() 执行
2. 实现 Runnable 接口
* 实现 Runnable 接口
* 获取实现 Runnable 接口的实例，作为参数，创建 Thread 实例
* 执行 Thread.start() 启动线程
3. 实现 Callable 接口，结合 FutureTask 使用
* 实现 Callable 接口
* 以 Callable 的实现类作为参数，创建 FutureTask 实例
* 将 FutureTask 作为 Thread 的参数，创建 Thread 实例
* 通过 Thread.start() 启动线程
* 通过 FutureTask.get() 阻塞获取线程的返回值
4. 利用该线程池 ExecutorService、Callable、Future 实现
* 创建线程池（可以利用 JDK 的 Executors，也可以自己实现）
* 创建 Callable 或 Runnable 任务，提交到线程池
* 通过返回的 Future.get() 获取返回的结果

关于 Thread 或者 Runnable，首先 Runnable 是接口，实现了该接口的类还可以继承其他类，更灵活；其次，Runnable 任务可以在 Executors 中或者 ExecutorService 提交执行。

Future 以及 Callable：Callable 和 Runnable 一样，都是代表抽象的计算任务，其中的 call() 方法作用与 run() 一样，但是会有一个返回值。Future 表示一个任务的声明周期，并提供了相应的方法来判断是否已经完成或取消，以及获取任务的结果。ExecutorService 中所有的 submit() 方法都会返回一个 Future。

Callable 和 Runnable 的区别：
1. Callable 定义的方法是 call()，而 Runnable 定义的方法是 run()
2. Callable 的 call() 方法可以有返回值，而 Runnable 的 run() 方法不能有返回值
3. Callable 的 call() 方法可以抛出异常，而 Runnable 的 run() 方法不能抛出异常