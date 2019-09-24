### 直接看知识点，未免感觉枯燥，通过提出一系列问题，然后去搜索、思考，然后得到解答，或许更有意思。

### 简述 Java 内存模型的 happens-before 原则

happens-before 口诀：如果两个操作之间具有 happens-before 关系，那么前一个操作的结果就会对后面一个操作可见。是 Java 内存模型中定义的两个操作之间的偏序关系。

常见的 happens-before 规则：
1. 程序顺序规则：一个线程中的每一个操作，happens-before 于该线程中的任意后序操作。（如果只有一个线程的操作，那么前一个操作的结果肯定会对后续的操作可见）
2. 锁规则：对一个锁的解锁，happens-before 于随后对这个锁的加锁。（这个最常见的就是 synchronized 方法和 synchronized 代码块）
3. volatile 变量规则：对一个 volatile 域的写，happens-before 于任意后续对这个 volatile 域的读。该规则在 ConcurrentHashMap 中读操作不需要加锁中有很好的体现。
4. 传递性：如果 A happens-before B，且 B happens-before C，那么 A happens-before C。
5. 线程启动规则：Thread 对象的 start() 方法 happens-before 此线程的每一个动作。
6. 线程终止规则：线程的所有操作都 happens-before 对此线程的终止检测，可以通过 Thread.join() 方法结束、Thread.isAlive() 的返回值等手段检测到线程已经终止执行。
7. 线程中断规则：对线程 interrupt() 方法的调用 happens-before 发生于被中断线程的代码检测到中断时事件的发生。

### 简述 ThreadLocal 的实现原理

首先，在每个线程 Thread 内部有一个 ThreadLocal.ThreadLocalMap 类型的成员变量 threadLocals，ThreadLocalMap 是 ThreadLocal 的内部类。这个 threadLocals 就是用来存储实际的变量副本的，键值为当前 ThreadLocal 变量，value 为变量副本。

初始时，在 Thread 里面，threadLocals 为空，当通过 ThreadLocal 变量调用 get() 方法或者 set() 方法，就会对 Thread 类中的 threadLocals 进行初始化，并且以当前 ThreadLocal 变量为键值，以 ThreadLocal 要保存的副本变量为 value，存到 threadLocals。然后在当前线程里面，如果要使用副本变量，就可以通过 get() 方法在 threadLocals 里面查找。

最常见的 ThreadLocal 使用场景为：用来解决数据库连接、Session 管理等。

由于请求中的一个事务涉及多个 DAO 操作，而这些 DAO 中的 Connection 不能从连接池中获得，如果从连接池获得的话，两个 DAO 就用到了两个 Connection，这样的话是没有办法完成一个事务的。DAO 中的 Connection 如果是从 ThreadLocal 中获得 Connection 的话，那么这些 DAO 就会被纳入到同一个 Connection 之下。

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

Future 以及 Callable：Callable 和 Runnable 一样，都是代表抽象的计算任务，其中的 call() 方法作用与 run() 一样，但是会有一个返回值。Future 表示一个任务的生命周期，并提供了相应的方法来判断是否已经完成或取消，以及获取任务的结果。ExecutorService 中所有的 submit() 方法都会返回一个 Future。

Callable 和 Runnable 的区别：
1. Callable 定义的方法是 call()，而 Runnable 定义的方法是 run()
2. Callable 的 call() 方法可以有返回值，而 Runnable 的 run() 方法不能有返回值
3. Callable 的 call() 方法可以抛出异常，而 Runnable 的 run() 方法不能抛出异常

### Java 线程池使用有界队列实现时的饱和策略有哪些？

[线程池的使用](http://chengfeng96.com/blog/2018/11/06/Java%E5%B9%B6%E5%8F%91%E7%BC%96%E7%A8%8B%E4%B9%8B%E7%BA%BF%E7%A8%8B%E6%B1%A0%E7%9A%84%E4%BD%BF%E7%94%A8/)

管理队列任务：在有限的线程池中会限制可并发执行的任务数量，如果无限制地创建线程，那么将导致不稳定性，可以通过采用固定大小的线程池（而不是每收到一个请求就创建一个新线程）来解决这个问题。如果新请求的到达速率超过了线程池的处理速率，那么新到来的请求将累积起来。在线程池中，这些请求会在一个由 Executor 管理的 Runnable 队列中等待，而不会像线程那样去竞争 CPU 资源。

ThreadPoolExecutor 允许提供一个 BlockingQueue 来保存等待执行的任务。基本的任务排队方法有 3 种：无界队列、有界队列和同步移交。
* 无界队列：newFixedThreadPool 和 newSingleThreadExecutor 在默认情况下将使用一个无界的 LinkedBlockingQueue。如果所有工作线程都处于忙碌状态，那么任务将在队列中等候。如果任务持续快速地到达，并且超过了线程池处理它们地速度，那么队列将无限制地增加。
* 有界队列：一种更稳妥地资源管理策略，例如 ArrayBlockingQueue、有界地 LinkedBlockingQueue、PriorityBlockingQueue。有界队列有助于避免资源耗尽的情况发生，但它又带来了新的问题：当队列填满后，新的任务该怎么办？在使用有界的工作队列时，队列的大小与线程池的大小必须一起调节。如果线程池较小而队列较大，那么有助于减少内存使用量，降低 CPU 的使用率，同时还可以减少上下文切换，但付出的代价是可能会限制吞吐量。
* 同步移交：对于非常大或者无界的线程池，可以使用SynchronousQueue 来避免任务排队，以及直接将任务从生产者移交给工作者线程。SynchronousQueue 不是一个真正的队列，而是一种在线程之间进行移交的机制。要将一个元素放入 SynchronousQueue 中，必须有另一个线程正在等待接受这个元素。如果没有线程正在等待，并且线程池的当前大小小于最大值，那么 ThreadPoolExecutor 将创建一个新的线程，否则根据饱和策略，这个任务将被拒绝。使用直接移交将更高效，因为任务会直接移交给执行它的线程，而不是被首先放在队列中，然后由工作者线程从队列中提取该任务。只有当线程池是无界的或者可以拒绝任务时，SynchronousQueue 才有实际价值。在 newCachedThreadPool 工厂方法中就使用了 SynchronousQueue。

只有当任务相互独立时，为线程池或工作队列设置界限才是合理的。如果任务之间存在依赖性，那么有界的线程池或队列就可能导致线程“饥饿”死锁问题，此时应该使用无界的线程池，例如 newCachedThreadPool。

饱和策略：当有界队列被填满后，饱和策略开始发挥作用。主要有三种饱和策略：
* 终止策略：是默认的饱和策略，该策略将抛出未检查的 RejectedExecutionException。调用者可以捕获这个异常，根据需求编写自己的处理代码。
* 抛弃策略：当新提交的任务无法保存到队列中等待执行时，抛弃策略会悄悄抛弃该任务。
* 调用者执行策略：实现了一种调节机制，该策略既不会抛弃任务，也不会抛出异常，而是将某些任务回退到调用者，从而降低新任务的流量。它不会在线程池的某个线程中执行新提交的任务，而是在一个调用了 execute() 的线程中执行该任务。

### 启动线程时， start() 方法和 run() 方法的区别是什么？

用 start() 方法来启动线程，真正实现了多线程运行，这时无需等待 run() 方法体代码执行完毕而直接执行下面的代码。通过调用 Thread 类的 start() 方法来启动一个线程，这时此线程处于就绪（可运行）状态，并没有运行。一旦得到 CPU 时间片，就开始执行 run() 方法，这里的 run() 称为线程体，它包含了要执行的这个线程的内容，run() 方法运行结束，此线程随即终止。

run() 方法只是类的一个普通方法而已，如果直接调用 run() 方法，程序中依然只有主线程这一个线程，其程序执行路径还是只有一条，还是要顺序执行，还是要等待 run() 方法体执行完毕后才可继续执行下面的代码，这样就没有达到多线程的目的。

总结：调用 start() 方法方可启动线程，而 run() 方法只是 Thread 的一个普通方法调用，还是在主线程里执行。

### 介绍一下 AbstractQueuedSynchronizer？

AbstractQueuedSynchronizer（以下简称 AQS），是一个提供了锁和同步功能的抽象类，它为许多 Java 的并发类提供了同步方式：例如 CountDownLatch、ReentrantLock、ReentrantReadWriteLock 等。作为一个没有抽象方法的抽象类，AQS 在使用时需要被继承，而且其文档建议通过一个 non-public 的内部类来继承 AQS。因此，其定位在于实现一个帮助类，为包含它的类提供同步和锁的相关功能。从使用上来说，AQS 的功能可以分为两种：独占和共享。对于这两种功能，有一个很常用的类：ReentrantReadWriteLock，其就是通过两个内部类来分别实现了这两种功能，提供了读锁和写锁的功能。但子类实现时，只能实现其中的一种功能，即要么是独占功能，要么是共享功能。

提供了一个基于 FIFO 队列，可以用于构建阻塞锁或者同步容器的基础框架，AQS 是基于 FIFO 队列的实现，因此必然存在一个个节点，Node 就是一个节点。对于 FIFO 队列的各种操作在 AQS 中已经实现了，AQS 的子类一般只需要重写 tryAcquire(int arg) 和 tryRelease(int arg) 两个方法即可。使用一个 int 类型的变量 state 来表示当前同步块的状态。子类必须定义更改此状态的受保护的方法，并定义哪种状态对于此对象意味着被获取或被释放锁。假定这些条件之后，此类中的其他方法就可以实现所有排队和阻塞机制。

tryAcquire(int arg) 试图在独占模式下获取对象的锁。此方法会去查询是否允许它在独占模式下获取对象的锁，如果允许，则获取它。可以用此方法来实现 Lock.tryLock() 方法。

acquire(int arg) 以独占模式获取锁，忽略中断。通过至少调用一次 tryAcquire(int arg) 来实现此方法，并在成功时返回。否则在成功之前，一直调用 tryAcquire(int arg) 将线程加入队列，线程可能重复被阻塞或不被阻塞。可以使用此方法来实现 Lock.lock() 方法。

tryRelease(int arg) 试图设置状态来反映独占模式下的一个锁的释放。

release(int arg) 以独占模式释放对象的锁。如果 tryRelease(int arg) 返回 true，则通过消除一个或多个线程的阻塞来实现此方法。可以使用此方法来实现 Lock.unlock() 方法。

tryAcquireShared(int arg) 试图在共享模式下获取对象的锁。此方法应该查询是否允许它在共享模式下获取对象的锁，如果允许，则获取它。

tryReleaseShared(int arg) 试图设置状态来反映共享模式下的一个锁的释放。

### 介绍一下 Condition

Java 线程通信最常用的三种方式：
1. volatile 共享变量轮询
2. synchronized 下使用 Object 的 wait() 和 notify() 方法
3. ReentrantLock 下使用 Condition 的 await() 和 signal() 方法

Condition 的作用是对锁进行更精确的控制。Condition 中的 await() 方法相当于 Object 的 wait() 方法，Condition 中的 sinal() 方法相当于 Object 的 notify() 方法，Condition 中的 signalAll() 相当于 Object 的 notifyAll() 方法。不同的是，Object 中的 wait()，notify()，notifyAll() 方法是和同步锁（synchronized 关键字）捆绑使用的；而 Condition 是需要和互斥锁/共享锁捆绑使用的。

在使用 notify() 方法进行通知时，被通知的线程却是由 JVM 随机选择的，而 ReentrantLock 和 Condition 类结合使用可以达到有选择性的进行线程通知，在调度上更加灵活。对于同一个锁，可以创建多个 Condition，在不同的情况下使用不同的 Conditon。例如多线程读/写一个缓冲区：当向缓冲区写入数据之后，唤醒读线程；当从缓冲区读出数据之后，唤醒写线程；并且当缓冲区满的时候，写线程需要等待；当缓冲区为空时，读线程需要等待。如果采用 Object 类中的 wait(), notify(), notifyAll() 实现该缓冲区，当向缓冲区写入数据唤醒读线程时，不可能通过 notify() 或 notifyAll() 明确地指定唤醒读线程，而只能通过 notifyAll 唤醒所有线程（但是 notifyAll() 无法区分唤醒的线程是读线程还是写线程）。但是，通过 Condition，就能明确地指定唤醒读线程。

### 介绍一下 ReentrantLock

[Java 中的锁](https://tech.meituan.com/2018/11/15/java-lock.html)

ReentrantLock 是 java.util.concurrent.locks 中的一个可重入锁类。在高竞争条件下有很好的性能，且可以中断。ReentrantLock 是基于 AQS（AbstractQueuedSynchronizer）实现的。AQS 是基于 FIFO 队列的实现，整个 AQS 是典型的模板模式的应用，对于 FIFO 队列的各种操作在 AQS 中已经实现了，AQS 的子类一般只需要重写 tryAcquire(int arg) 和 tryRelease(int arg) 两个方法即可。

ReentrantLock 中有一个抽象类 Sync，继承自 AbstractQueuedSynchronizer。ReentrantLock 根据传入构造方法的布尔类型参数实例化出 Sync 的实现类 FairSync 和 NonFairSync，分别表示公平的 Sync 和非公平的 Sync。FairSync 和 NonFairSync 都是 ReentrantLock 的静态内部类。Sync 是一个抽象类，而 FairSync 和 NonFairSync 则是具体类，分别对应了公平锁和非公平锁。

所谓的公平性，是针对获取锁而言的，如果一个锁是公平的，那么每次都是同步队列中的第一个节点获取到锁，而非公平锁则不一定，有可能刚释放的线程再次获取到锁。平时用的比较多的是非公平锁，所以看下非公平锁是如何实现的。假设线程 1 调用了 ReentrantLock.lock() 方法，那么线程 1 将会独占锁，这个调用链比较简单：

第一个获取锁的线程就做了两件事情：
1. 设置 AbstractQueuedSynchronizer 的 state 为 1（同步状态，0 表示未锁）
2. 设置 AbstractOwnableSynchronizer 的 thread 为当前线程（这个是 AQS 父类 AbstractOwnableSynchronizer 的属性，表示独占模式同步器的当前拥有者）
```java
final void lock() {
    if (compareAndSetState(0, 1)) {
        setExclusiveOwnerThread(Thread.currentThread());
    } else {
        acquire(1);
    }
}
```
3. 当第二个线程想要获取锁时，会执行 else 语句，调用 acquire() 方法，进而调用 tryAcquire() 方法，如果 tryAcquire() 返回失败，则将其加入等待队列。

#### 为什么最常用的是非公平锁
* 公平锁：加锁前检查是否有排队等待的线程，有限排队等待的线程，先来先得
* 非公平锁：加锁时不考虑排队等待的问题，直接尝试获取锁，获取不到自动到队尾等待

非公平锁性能比公平锁高 5~10 倍，因为公平锁需要在多核的情况下维护一个队列。

### Java 中的 ReentrantLock 的使用场景

1. 需要使用可重入锁时，即当该子程序正在运行时，可以再次进入并执行它（并行执行时，个别的执行结果，都符合设计时的预期）。可重入锁又名递归锁，是指在同一个线程在外层方法获取锁的时候，再进入该线程的内层方法会自动获取锁（前提锁对象是同一个对象或者 class），不会因为之前已经获取过还没释放而阻塞。
2. 并发竞争很高的情况下
3. 需要使用可中断锁
4. 尝试等待执行：如果发现该操作已经在执行，则尝试等待一段时间，等待超时则不执行
5. 如果发现该操作已经在执行中则不再执行（有状态执行）。例如：用在定时任务时，如果任务执行时间可能超过下次计划执行时间，确保该有状态任务只有一个正在执行，忽略重复触发。

### Java 中 synchronized 与 Lock 的区别，使用场景

1. Lock 可以使用 Condition 进行线程之间的调度，synchronized 则使用 Object 对象本身的 notify, wait, notifyAll 调度机制。Condition 是 Java5 以后出现的机制，它有更好的灵活性，而且在一个对象里面可以有多个 Condition（即对象监视器），则线程可以注册在不同的 Condition 上，从而可以有选择性地调度线程，更加灵活。synchronized 就相当于整个对象只有一个单一的 Condition（即该对象本身），所有的线程都注册在它身上，线程调度的时候调度所有的注册线程，没有选择权，会出现相当大的问题。
2. Lock 的锁定是通过代码实现的，而 synchronized 是在 JVM 层面上实现。synchronized 在锁定时，如果方法块抛出异常，JVM 会自动将锁释放掉，不会因为出了异常没有释放锁造成线程死锁。但是 Lock 的话就享受不到 JVM 带来自动的功能，出现异常时必须在 finally 子句中将锁释放掉，否则会引起死锁。
3. 通过 Lock 可以知道线程有没有成功获取到锁，而这个是 synchronized 无法办到的。
4. synchronized 的局限性：Lock 提供一种显式的，可轮询的定时的以及可中断的锁获取操作，synchronized 是无法中断一个正在等候获得锁的线程，使用 synchronized 的线程在等待锁时是不能响应中断的。

轮询锁：当不能同时获得所有锁时，可以使用轮询锁或者定时锁避免死锁。当一个线程需要获取多个锁时，已获得一部分锁，但是另一部分不可得，此时会返回失败，释放已获得锁，重新尝试获取所有的锁。

总之，如果这个获取锁的线程由于要等待 IO 或者其他原因（比如调用 sleep() 方法）被阻塞了，但是又没有释放锁，其他线程便只能干巴巴地等待，试想一下，这多么影响程序执行效率。因此就需要一种机制，可以不让等待地线程一直无限期地等待下去（比如只等待一定的时间或者能够响应中断），通过 Lock 就可以办到。

再举个例子：当有多个线程读写文件时，读操作和写操作会发生冲突，写操作和写操作会发生冲突，但是读操作和读操作不会发生冲突。但是采用 synchronized 关键字来实现同步的话，就会导致一个问题：如果多个线程都只是进行读操作，所以当一个线程正在进行读操作时，其他线程只能等待无法进行读操作。因此就需要一种机制来使得多个线程都只是进行读操作时，线程之间不会发生冲突，通过 Lock 就可以办到。

### Java 中 synchronized 代码块的实现，以及Jdk1.6对锁的优化

被 synchronized 关键字修饰的代码块在被编译成字节码的时候，会在该代码块开始和结束的时候插入 monitorenter 和 monitorexit 指令。任何对象都有一个 monitor 与之关联，当且一个 monitor 被持有后，它将处于锁定状态。线程执行到 monitorenter 指令时，将会尝试获取对象所对应的 monitor 的所有权，即尝试获得对象的锁。虚拟机在执行这个指令的时候会检查对象的锁状态是否为空或当前线程是否已经拥有该对象锁，如果是，则将对象锁的计数器加 1，直接进入同步代码块执行；如果不是当前线程，则要阻塞等待，直到锁释放。执行 monitorexit 的线程必须是对象 monitor 的所有者，指令执行时，monitor 的计数器将减 1，如果减 1 后计数器为 0，那么线程将退出 monitor，不再是这个 monitor 的所有者。其他被这个 monitor 阻塞的线程可以尝试去获取这个 monitor 的所有权。

synchronized 是通过对象内部的一个叫做监视器锁（monitor）来实现的。但是监视器锁本质又是依赖于底层的操作系统的 Mutex Lock 来实现的。而操作系统实现线程之间的切换就需要从用户态转换到内核态，这个成本非常高，状态之间的转换需要相对比较长的时间，这就是为什么 synchronized 效率低的原因。因此，这种依赖于操作系统 Mutex Lock 所实现的锁，我们称之为“重量级锁”。JDK1.6 以后，为了减少获得锁和释放锁所带来的性能消耗，引入了“轻量级锁”和“偏向锁”。

无锁 -> 偏向锁 -> 轻量级锁（利用 CAS 原理，避免重量级锁的消耗）-> 重量级锁。需要注意的是，锁可以升级却不可以降级。
![对象头](https://github.com/chinhucs/learn-by-asking/blob/master/img/object-head.png)
理解轻量级锁，必须从 HotSpot 虚拟机的对象头的内存布局来介绍，HotSpot 虚拟机对象头由两部分组成，第一部分是存储对象自身运行时数据，如哈希码、GC 分代年龄，锁标志位等，官方称为 Mark Word，它是实现轻量级锁和偏向锁的关键。

在代码进入同步块的时候，如果同步对象处于无锁状态（锁标志位为“01”状态，是否为偏向锁为“0”），虚拟机首先将在当前线程的栈帧中新建一个名为锁记录（Lock Record）的空间。然后虚拟机将使用 CAS 操作尝试将对象头中的 Mark Word 更新为指向当前线程 Lock Record 的指针，如果这个更新执行成功了，那么这个线程就拥有了这个对象的锁，并且将 Mark Word 中的标志位改为 00，即表示该对象处于轻量级锁状态。如果这个状态更新失败了，虚拟机将会检查对象中的 Mark Word 是否指向当前线程的栈帧，如果是，则直接进入同步代码块执行；如果不是，说明有线程竞争。如果有两个以上的线程在抢占资源，那轻量级锁就不再有效，要膨胀为重量级锁，锁的状态更改为 10，Mark Word 中存储的就是指向互斥量（重量级锁）的指针，后面等待锁的进程就要进入阻塞状态。

轻量级锁性能提升的依据是，对于绝大多数的锁，在整个同步周期都是不存在竞争的，这是一个经验数据。如果没有竞争，轻量级锁使用 CAS 操作避免使用系统互斥量的开销。

偏向锁：轻量级锁的引入是为了提升在没有线程竞争的情况下，执行同步代码的效率的。那么还有一种特殊情况就是，始终只有一个线程在执行同步代码块，在这种情况下，即使使用轻量级锁，也是需要多个 CAS 操作的。当开启了偏向锁功能，当代码进入同步块的时候，虚拟机会检查当前线程是否处于无锁状态“01”，标志位为“0“，没有偏向锁，那么线程就会使用 CAS 操作竞争锁，如果竞争成功，则将 Mark Word 中线程 ID 设置为当前线程 ID。持有偏向锁的线程以后在每次进入这个锁相关的同步代码块的时候，虚拟机不再使用任何的同步操作，只检查对象头中是否是当前线程 ID，如果是直接进入，省去了 CAS 操作。当另外一个线程获取该对象锁的时候，偏向模式就会宣告结束。根据锁对象的当前状态，撤销偏向锁后恢复无锁状态或轻量级锁状态，之后的操作就如同上述轻量级锁的介绍。

### Java 中的线程池实现有哪些？FixedThreadPool 底层使用的是什么任务队列？

线程是稀缺资源，如果被无限制的创建，不仅会消耗系统资源，还会降低系统的稳定性，合理的使用线程池对线程进行统一分配、调优和监控，有以下好处：
1. 降低资源消耗
2. 提高响应速度
3. 提高线程的客观理性

Java5 中引入的 Executor 框架把任务的提交和执行进行解耦，只需要定义好任务，然后提交给线程池，而不用关心该任务是如何执行、被哪个线程执行，以及什么时候执行。

ThreadPoolExecutor 构造函数的一些重要参数：
* corePoolSize：池中所保存的线程数，包括空闲线程。需要注意的是在初创建线程池时线程不会立即启动，直到有任务提交才开始启动线程并逐渐使线程数目达到 corePoolSize。
* maximumPoolSize：池中允许的最大线程数。需要注意的是当核心线程满且阻塞队列也满时才会判断当前线程数是否小于最大线程数，并决定是否创建新线程
* keepAliveTime：当线程数大于核心线程数时，多余的空闲线程最多存活时间
* workQueue：当线程数目超过核心线程数量时，用于保存任务的队列。主要有 3 种类型的 BlockingQueue 可供选择：无界队列、有界队列、同步移交队列。
* handler：阻塞队列已满且线程数达到最大值时所采取的饱和策略。终止、抛弃、调用者运行。

四种线程池的实现：
* newFixedThreadPool：创建固定大小的线程池，每提交一个任务就创建一个线程，直到达到最大数量。
* newSingleThreadPool：创建一个单线程的线程池。如果线程异常结束会创建一个新的线程。可以保证任务按照在队列中的顺序来串行执行。
* newCachedThreadPool：创建一个可缓存的线程池，当当前需求小于线程池数量时将回收一部分线程；如果超过了线程池数量，则添加新的线程，线程池的规模不受限制
* newScheduledThreadPool：创建固定长度的线程池，且同时以延时或定时的方法来执行任务。

如何确定使用线程池的大小（CPU 密集型通常设置为 N<sub>cpu</sub> + 1，IO 密集型数量设置的应该更多）。并发库中的 BlockingQueue，阻塞队列，该类主要提供了两个方法 put() 和 take()，前者将一个对象放到队列中，如果队列已经满了，就等待直到有空闲节点；后者从 head 取一个对象，如果没有对象，就等待直到有可取的对象。

FixedThreadPool 和 SingleThreadPool 都是采用无界的 LinkedBlockingQueue 实现。LinkedBlockingQueue 中引入了两把锁，takeLock 和 putLock，显然分别是用于 take 操作和 put 操作的。既然 LinkedBlockingQueue 入队和出队用的是不同的锁，那么 LinkedBlockingQueue 可以同时进行入队和出队。但是由于使用链表实现，所以查找速度会慢一些。CachedThreadPool 使用的是 SynchonousQueue。

线程池的任务队列包括三种：无界队列、有界队列和同步移交。
* 无界队列：当请求不断增加时，队列将无限增加，因此会出现资源耗尽的情况
* 有界队列：如 LinkedBlockingQueue，ArrayBlockingQueue 等，可以避免资源耗尽的情况，但是可能会出现队列填满后新任务如何处理的问题。执行饱和策略：终止，抛出异常；抛弃，抛弃该任务；调用者执行，将任务返回给调用者。一般是任务的大小和线程池的大小一起调节
* 同步移交。对于非常大的队列或者无界队列，里面的任务可能会长时间排队等待。可以直接使用同步移交队列将任务直接交给工作者线程执行。同步移交并不是真正的队列，只是一种在线程之间移交的机制。

### Java 中的线程有几种状态？什么状态是阻塞状态？

1. 就绪状态（New）：新创建了一个线程对象
2. 就绪状态（Runnable）：线程对象创建后，其他线程调用了该对象的 start() 方法。该状态的线程位于可运行线程池中，变得可运行，等待获取 CPU 的使用权
3. 运行状态（Running）：就绪状态的线程获取了 CPU，执行程序代码
4. 阻塞状态（Blocked）：阻塞状态是线程因为某种原因放弃 CPU 使用权，暂时停止运行。直到线程进入就绪状态，才有机会转到运行状态。
5. 死亡状态（Dead）：线程执行完了或者因异常退出了 run() 方法，该线程结束生命周期

阻塞状态的情况分三种：
* 等待阻塞：运行的线程执行 wait() 方法，JVM 会把该线程放入等待池中
* 同步阻塞：运行的线程在获取对象的同步锁时，如果该同步锁被别的线程占用，则 JVM 会把该线程放入锁池中
* 其他阻塞：运行的线程执行 sleep() 或 join() 方法，或者发出了 I/O 请求时，JVM 会把该线程设置为阻塞状态。当 sleep() 状态超时、join() 等待线程终止或超时、或者 I/O 处理完毕，线程重新转入就绪状态

### 怎么去看一个 Java 进程中有哪些线程处于阻塞状态的？

使用 jstack 命令

### synchronized 的实现（无锁队列等）

synchronized 的底层实现主要依靠 Lock-Free（CAS）的队列，基本思路是自旋后阻塞，竞争切换后继续竞争锁，稍微牺牲了公平性，但获得了高吞吐量。

在 Java 中每个对象都有一个 monitor 对象与之对应，在重量级锁的状态下，对象的 mark word 存放的是一个指针，指向了与之对应的 monitor 对象。这个 monitor 对象就是实现重量锁的关键。注意我这里说的是实现重量锁的关键，所以偏向锁、轻量锁在实现上和 monitor 是没有关系的。

一个 monitor 对象包括这么几个关键字段：ContentionList，EntryList ，WaitSet，owner。其中 ContentionList、EntryList 、WaitSet 都是由 ObjectWaiter 的链表结构，owner 指向持有锁的线程。

![monitor 对象结构](https://github.com/chinhucs/learn-by-asking/blob/master/img/monitor-structure.png)

1. 线程状态及状态转换：当多个线程同时请求某个对象监视器时，对象监视器会设置几种状态用来区分请求的线程：
* Contention List：所有请求锁的线程将被首先放置到该竞争队列
* Entry List：Contention List 中那些有资格成为候选人的线程被移到 Entry List
* Wait Set：那些调用 wait 方法被阻塞的线程被放置到 Wait Set
* OnDeck：任何时刻最多只能有一个线程正在竞争锁，该线程称为 OnDeck
* Owner：获得锁的线程称为 Owner
* !Owner：释放锁的线程

新请求锁的线程将首先被加入到 ConetentionList 中，当某个拥有锁的线程（Owner 状态）调用 unlock 之后，如果发现 EntryList 为空则从  ContentionList 中移动线程到 EntryList，下面说明下 ContentionList 和 EntryList 的实现方式：

ContentionList 虚拟队列。ContentionList 并不是一个真正的 Queue，而只是一个虚拟队列，原因在于 ContentionList 是由 Node 及其 next  指针逻辑构成，并不存在一个 Queue 的数据结构。ContentionList 是一个先进先出（FIFO）的队列，每次新加入 Node 时都会在队头进行，通过  CAS 改变第一个节点的的指针为新增节点，同时设置新增节点的 next 指向后续节点，而取的操作则发生在队尾。显然，该结构其实是个 Lock-Free  的队列。

EntryList。EntryList 与 ContentionList 逻辑上同属等待队列，ContentionList 会被线程并发访问，为了降低对 ContentionList 队尾的争用，而建立 EntryList。Owner 线程在 unlock 时会从 ContentionList 中迁移线程到 EntryList，并会指定 EntryList 中的某个线程（一般为 Head）为 Ready（OnDeck）线程。Owner 线程并不是把锁传递给 OnDeck 线程，只是把竞争锁的权利交给 OnDeck，OnDeck 线程需要重新竞争锁。这样做虽然牺牲了一定的公平性，但极大的提高了整体吞吐量，在 Hotspot 中把 OnDeck 的选择行为称之为“竞争切换”。

OnDeck 线程获得锁后即变为 owner 线程，无法获得锁则会依然留在 EntryList 中，考虑到公平性，在 EntryList 中的位置不发生变化（依然在队头）。如果 Owner 线程被 wait 方法阻塞，则转移到 WaitSet 队列；如果在某个时刻被 notify/notifyAll 唤醒，则再次转移到 EntryList。

2. 自旋锁

那些处于 ContetionList、EntryList、WaitSet 中的线程均处于阻塞状态，阻塞操作由操作系统完成（在 Linxu 下通过 pthread_mutex_lock 函数）。线程被阻塞后便进入内核（Linux）调度状态，这个会导致系统在用户态与内核态之间来回切换，严重影响锁的性能

缓解上述问题的办法便是自旋，其原理是：当发生争用时，若 Owner 线程能在很短的时间内释放锁，则那些正在争用锁的线程可以稍微等一等（自旋）， 在 Owner 线程释放锁后，争用线程可能会立即得到锁，从而避免了系统阻塞。但 Owner 运行的时间可能会超出了临界值，争用线程自旋一段时间后还是无法获得锁，这时争用线程则会停止自旋进入阻塞状态（后退）。基本思路就是自旋，不成功再阻塞，尽量降低阻塞的可能性，这对那些执行时间很短的代码块来说有非常重要的性能提高。自旋锁有个更贴切的名字：自旋-指数后退锁，也即复合锁。很显然，自旋在多处理器上才有意义。

还有个问题是，线程自旋时做些啥？其实啥都不做，可以执行几次 for 循环，可以执行几条空的汇编指令，目的是占着 CPU 不放，等待获取锁的机 会。所以说，自旋是把双刃剑，如果旋的时间过长会影响整体性能，时间过短又达不到延迟阻塞的目的。显然，自旋的周期选择显得非常重要，但这与操作系统、硬件体系、系统负载等诸多场景相关，很难选择，如果选择不当，不但性能得不到提高，可能还会下降，因此大家普遍认为自旋锁不具有扩展性。

### CAS 底层实现原理

CAS 为什么会引入本地延迟？这要从 SMP（对称多处理器）架构说起，下图大概表明了 SMP 的结构：
![SMP（对称多处理器）架构](https://github.com/chinhucs/learn-by-asking/blob/master/img/smp-structure.png)
其意思是所有的 CPU 会共享一条系统总线（BUS），靠此总线连接主存。每个核都有自己的一级缓存，各核相对于 BUS 对称分布，因此这种结构称为“对称多处理器”。

而 CAS 的全称为 Compare-And-Swap，是一条 CPU 的原子指令，其作用是让 CPU 比较后原子地更新某个位置的值，经过调查发现，其实现方式是基于硬件平台的汇编指令，就是说 CAS 是靠硬件实现的，JVM 只是封装了汇编调用，那些 AtomicInteger 类便是使用了这些封装后的接口。

Core1 和 Core2 可能会同时把主存中某个位置的值 Load 到自己的 L1 Cache 中，当 Core1 在自己的 L1 Cache 中修改这个位置的值时，会通过总线，使 Core2 中 L1 Cache 对应的值“失效”，而 Core2 一旦发现自己 L1 Cache 中的值失效（称为 Cache 命中缺失）则会通过总线从内存中加载该地址最新的值，大家通过总线的来回通信称为“Cache 一致性流量”，因为总线被设计为固定的“通信能力”，如果 Cache 一致性流量过大，总线将成为瓶颈。而当 Core1 和 Core2 中的值再次一致时，称为“Cache 一致性”，从这个层面来说，锁设计的终极目标便是减少 Cache 一致性流量。

而 CAS 恰好会导致 Cache 一致性流量，如果有很多线程都共享同一个对象，当某个 Core CAS 成功时必然会引起总线风暴，这就是所谓的本地延迟，本质上偏向锁就是为了消除 CAS，降低 Cache 一致性流量。

### Java 中的锁优化

锁消除、锁粗化、偏向锁、轻量级锁、自旋锁等。

#### 锁消除

锁消除是指虚拟机即时编译器在运行时，对一些代码上要求同步，但是被检测到不可能存在共享数据竞争的锁进行消除。锁消除的主要判定依据来源于逃逸分析的数据支持，如果判断在一段代码中，堆上的所有数据都不会逃逸出去从而被其他线程访问到，那就可以把它们当做栈上数据对待，认为它们是线程私有的，同步加锁自然就无须进行。

#### 锁粗化

原则上，我们在编写代码的时候，总是推荐将同步块的作用范围限制得尽量小——只在共享数据的实际作用域中才进行同步，这样是为了使得需要同步的操作数量尽可能变小，如果存在锁竞争，那等待锁的线程也能尽快拿到锁。

大部分情况下，上面的原则都是正确的，但是如果一系列的连续操作都对同一个对象反复加锁和解锁，甚至加锁操作是出现在循环体中的，那即使没有线程竞争，频繁地进行互斥同步操作也会导致不必要的性能损耗。如果虚拟机探测到有这样一串零碎的操作都对同一个对象加锁，将会把加锁同步的范围扩展（粗化）到整个操作序列的外部。

#### 轻量级锁

轻量级锁能提升程序同步性能的依据是“对于绝大部分的锁，在整个同步周期内都是不存在竞争的”，这是一个经验数据。 如果没有竞争，轻量级锁使用  CAS 操作避免了使用互斥量的开销，但如果存在锁竞争，除了互斥量的开销外，还额外发生了 CAS 操作，因此在有竞争的情况下，轻量级锁会比传统的重量级锁更慢。

#### 偏向锁

它的目的是消除数据在无竞争情况下的同步原语，进一步提高程序的运行性能。 如果说轻量级锁是在无竞争的情况下使用 CAS 操作去消除同步使用的互斥量，那偏向锁就是在无竞争的情况下把整个同步都消除掉，连 CAS 操作都不做了。这个锁会偏向于第一个获得它的线程，如果在接下来的执行过程中，该锁没有被其他的线程获取，则持有偏向锁的线程将永远不需要再进行同步。

### 读写锁

假设你的程序中涉及到对一些共享资源的读和写操作，且写操作没有读操作那么频繁。在没有写操作的时候，两个线程同时读一个资源没有任何问题，所以应该允许多个线程能在同时读取共享资源。但是如果有一个线程想去写这些共享资源，就不应该再有其它线程对该资源进行读或写（译者注：也就是说：读-读能共存，读-写不能共存，写-写不能共存）。这就需要一个读/写锁来解决这个问题。

在 Java 中 ReadWriteLock 的主要实现为 ReentrantReadWriteLock，其提供了以下特性：
1. 公平性选择：支持公平与非公平（默认）的锁获取方式，吞吐量非公平优先于公平。
2. 可重入：读线程获取读锁之后可以再次获取读锁，写线程获取写锁之后可以再次获取写锁
3. 可降级：写线程获取写锁之后，其还可以再次获取读锁，然后释放掉写锁，那么此时该线程是读锁状态，也就是降级操作。