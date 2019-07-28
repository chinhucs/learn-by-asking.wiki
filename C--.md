### 直接看知识点，未免感觉枯燥，通过提出一系列问题，然后去搜索、思考，然后得到解答，或许更有意思。

### C++ 中 free 和 delete 的区别

* 首先 free 对应的是 malloc；delete 对应的是 new；free 用来释放 malloc 出来的动态内存；delete 用来释放 new 出来的动态内存空间。
* new/delete 是 C++ 的操作符，而 malloc/free 是 C 中的函数
* new 做两件事，一是分配内存，而是调用类的构造函数；同样，delete 会调用类的析构函数和释放内存。而 malloc/free 只是分配和释放内存。

### C++ 创建对象的几种方式

C++ 中有三种创建对象的方法
```c++
#include <iostream>
using namespace std;
class A
{
private:
    int n;
public:
    A(int m) : n(m) {}
    ~A(){}
};
int main()
{
    A a(1); // 栈中分配
    A b = A(1); // 栈中分配
    A* c = new A(1); // 堆中分配
    delete c;
    return 0;
}
```

第一种和第二种没什么区别，一个隐式调用，一个显示调用，两者都是在进程的虚拟地址空间中的栈中分配内存，而第三种使用了 new，在堆中分配了内存；而栈中内存的分配和释放是由系统管理，而堆中内存的分配和释放必须由程序员手动释放。