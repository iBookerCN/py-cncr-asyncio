# 6 处理 CPU 密集型工作

本章涵盖

+   multiprocessing 库

+   创建进程池以处理 CPU 密集型工作

+   使用`async`和`await`管理 CPU 密集型工作

+   使用 MapReduce 在 asyncio 中解决 CPU 密集型问题

+   使用锁处理多个进程之间的共享数据

+   通过 CPU 和 I/O 密集型操作提高工作性能

到目前为止，我们一直专注于在并发运行 I/O 密集型工作时，我们可以通过 asyncio 获得性能提升。运行 I/O 密集型工作是 asyncio 的核心，而且按照我们迄今为止编写的代码，我们需要小心不要在我们的协程中运行任何 CPU 密集型代码。这似乎严重限制了 asyncio，但这个库的功能远不止处理 I/O 密集型工作。

asyncio 有一个 API 可以与 Python 的 multiprocessing 库交互。这让我们可以使用 async `await`语法以及与多个进程一起使用的 asyncio API。使用这个，我们可以在使用 CPU 密集型代码时获得 asyncio 库的好处。这允许我们在进行数学计算或数据处理等 CPU 密集型工作时获得性能提升，从而绕过全局解释器锁，充分利用多核机器。

在本章中，我们将首先学习 multiprocessing 模块，以便熟悉执行多个进程的概念。然后，我们将学习*进程池执行器*以及如何将它们钩入 asyncio。然后，我们将利用这些知识使用 MapReduce 解决 CPU 密集型问题。我们还将学习在多个进程之间管理共享状态，并介绍锁的概念以避免并发错误。最后，我们将探讨如何使用 multiprocessing 来提高第五章中提到的既 I/O 密集型又 CPU 密集型应用程序的性能。

## 6.1 介绍 multiprocessing 库

在第一章中，我们介绍了全局解释器锁。全局解释器锁防止 Python 字节码并行执行。这意味着，对于除了 I/O 密集型任务以外的任何任务，排除一些小异常，使用多线程不会提供任何性能优势，就像在 Java 和 C++等语言中那样。看起来我们可能无法在 Python 中找到解决方案来处理可并行化的 CPU 密集型工作，但这就是 multiprocessing 库提供解决方案的地方。

与我们的父进程通过创建线程来并行化任务不同，我们反而创建子进程来处理我们的工作。每个子进程都将拥有自己的 Python 解释器和受到 GIL（全局解释器锁）的影响，但我们将拥有多个解释器，每个解释器都有自己的 GIL。假设我们在一个拥有多个 CPU 核心的机器上运行，这意味着我们可以有效地并行化任何 CPU 密集型工作负载。即使我们的进程数量超过了核心数量，我们的操作系统也会使用抢占式多任务处理来允许我们的多个任务并发运行。这种设置既是并发的，也是并行的。

要开始使用多进程库，让我们先并行运行几个函数。我们将使用一个非常简单的 CPU 密集型函数，即从零计数到一个大数，以检查 API 的工作方式以及性能优势。

列表 6.1 使用多进程的并行进程

```
import time
from multiprocessing import Process

def count(count_to: int) -> int:
    start = time.time()
    counter = 0
    while counter < count_to:
        counter = counter + 1
    end = time.time()
    print(f'Finished counting to {count_to} in {end-start}')
    return counter

if __name__ == "__main__":
    start_time = time.time()

    to_one_hundred_million = Process(target=count, args=(100000000,))  ❶
    to_two_hundred_million = Process(target=count, args=(200000000,))

    to_one_hundred_million.start()                                     ❷
    to_two_hundred_million.start()

    to_one_hundred_million.join()                                      ❸
    to_two_hundred_million.join()

    end_time = time.time()
    print(f'Completed in {end_time-start_time}')
```

❶ 创建一个运行倒计时函数的进程。

❷ 启动进程。此方法会立即返回。

❸ 等待进程完成。此方法会阻塞，直到进程完成。

在前面的代码示例中，我们创建了一个简单的计数函数，该函数接受一个整数并逐个计数，直到我们数到传递给我们的整数。然后我们创建了两个进程，一个用于计数到 10 亿，另一个用于计数到 20 亿。`Process`类接受两个参数，一个`target`参数，表示我们希望在进程中运行的函数名称，以及一个`args`参数，表示传递给函数的参数元组。然后我们在每个进程中调用`start`方法。此方法会立即返回，并开始运行进程。在这个例子中，我们一个接一个地启动了这两个进程。然后我们在每个进程中调用`join`方法。这将导致我们的主进程阻塞，直到每个进程完成。如果没有这个，我们的程序几乎会立即退出并终止子进程，因为没有东西在等待它们的完成。列表 6.1 并行运行了两个计数函数；假设我们在至少拥有两个 CPU 核心的机器上运行，我们应该看到速度的提升。当这段代码在一个 2.5 GHz 8 核心的机器上运行时，我们得到了以下结果：

```
Finished counting down from 100000000 in 5.3844
Finished counting down from 200000000 in 10.6265
Completed in 10.8586
```

总的来说，我们的倒计时函数总共花费了略超过 16 秒，但我们的应用程序仅用了不到 11 秒就完成了。这使我们相对于顺序运行节省了大约 5 秒的时间。当然，当你运行这段代码时，你看到的结果将高度依赖于你的机器，但你应该看到与这个方向上相当的结果。

注意到在我们的应用程序中添加了之前没有的 `if __name__ == "__main__":` 这一行。这是多进程库的一个特性；如果你不添加这一行，你可能会收到以下错误：`An attempt has been made to start a new process before the current process has finished its bootstrapping phase.` 这种情况发生的原因是为了防止其他人可能无意中导入你的代码时启动多个进程。

这给我们带来了相当的性能提升；然而，这很尴尬，因为我们必须为每个启动的进程调用 `start` 和 `join`。我们也不知道哪个进程会先完成；如果我们想做一些像 `asyncio.as_completed` 的事情，在结果完成时进行处理，那我们就无能为力了。`join` 方法也不会返回目标函数返回的值；实际上，目前没有不用共享进程间内存就能获取函数返回值的方法！

这个 API 对于简单情况是有效的，但如果我们的函数需要获取返回值或者希望结果一出现就进行处理，那么它显然是不适用的。幸运的是，进程池为我们提供了一种处理这种情况的方法。

## 6.2 使用进程池

在上一个例子中，我们手动创建了进程，并调用它们的 `start` 和 `join` 方法来运行并等待它们。我们发现了这种方法存在几个问题，从代码质量到无法访问进程返回的结果。多进程模块提供了一个 API，让我们可以处理这个问题，称为*进程池*。

进程池是一个类似于我们在第五章中看到的连接池的概念。在这个情况下，区别在于，我们不是创建到数据库的连接集合，而是创建了一个可以用来并行运行函数的 Python 进程集合。当我们有一个希望在进程中运行的 CPU 密集型函数时，我们直接请求池为我们运行它。在幕后，这将在一个可用的进程中执行这个函数，运行它并返回该函数的返回值。为了了解进程池是如何工作的，让我们创建一个简单的进程池，并用它来运行几个“hello world”风格的函数。

列表 6.2 创建进程池

```
from multiprocessing import Pool

def say_hello(name: str) -> str:
    return f'Hi there, {name}'

if __name__ == "__main__":
    with Pool() as process_pool:                                 ❶
        hi_jeff = process_pool.apply(say_hello, args=('Jeff',))  ❷
        hi_john = process_pool.apply(say_hello, args=('John',))
        print(hi_jeff)
        print(hi_john)
```

❶ 创建一个新的进程池。

❷ 在一个单独的进程中运行 `say_hello` 函数，并传递参数 'Jeff '，然后获取结果。

在前面的列表中，我们使用 `with` `Pool()` `as` `process_pool` 创建了一个进程池。这是一个上下文管理器，因为一旦我们用完池，我们就需要适当地关闭我们创建的 Python 进程。如果我们不这样做，我们可能会遇到进程泄漏的问题，这可能导致资源利用率问题。当我们实例化这个池时，它将自动创建与你在其上运行的机器上的 CPU 核心数量相等的 Python 进程。你可以通过运行 `multiprocessing.cpu_count()` 函数来确定你有多少个 CPU 核心。当你调用 `Pool()` 时，你可以将 `processes` 参数设置为任何你想要的整数。默认值通常是一个很好的起点。

接下来，我们使用进程池的 `apply` 方法在单独的进程中运行我们的 `say_hello` 函数。这个方法看起来与我们之前使用 `Process` 类所做的方法很相似，其中我们传递了一个目标函数和一个参数元组。这里的区别是，我们不需要自己启动进程或对其调用 `join`。我们还得到了函数的返回值，这在之前的例子中是无法做到的。运行此代码，你应该会看到以下内容打印出来：

```
Hi there, Jeff
Hi there, John
```

这可以工作，但有一个问题。`apply` 方法会阻塞直到我们的函数完成。这意味着，如果每个 `say_hello` 调用需要 10 秒，我们的整个程序运行时间将大约是 20 秒，因为我们已经按顺序运行了事情，这抵消了并行运行的意义。我们可以通过使用进程池的 `apply_async` 方法来解决这个问题。

### 6.2.1 使用异步结果

在上一个示例中，每次对 `apply` 的调用都会阻塞，直到我们的函数完成。如果我们想要构建一个真正并行的流程，这是不行的。为了解决这个问题，我们可以使用 `apply_async` 方法代替。这个方法会立即返回一个 `AsyncResult`，并将在后台开始运行进程。一旦我们有了 `AsyncResult`，我们可以使用它的 `get` 方法来阻塞并获取函数调用的结果。让我们以我们的 `say_hello` 示例为例，并对其进行修改以使用异步结果。

列表 6.3 使用进程池异步结果

```
from multiprocessing import Pool

def say_hello(name: str) -> str:
    return f'Hi there, {name}'

if __name__ == "__main__":
    with Pool() as process_pool:
        hi_jeff = process_pool.apply_async(say_hello, args=('Jeff',))
        hi_john = process_pool.apply_async(say_hello, args=('John',))
        print(hi_jeff.get())
        print(hi_john.get())
```

当我们调用 `apply_async` 时，我们的两个 `say_hello` 调用将立即在不同的进程中开始。然后，当我们调用 `get` 方法时，我们的父进程将阻塞，直到每个进程返回一个值。这使得事物可以并发运行，但如果我们假设 `hi_jeff` 需要 10 秒，而 `hi_john` 只需要 1 秒，会发生什么？在这种情况下，由于我们首先在 `hi_jeff` 上调用 `get`，我们的程序将阻塞 10 秒，然后才打印出我们的 `hi_john` 消息，尽管我们实际上在 1 秒后就准备好了。如果我们想要在事情完成时立即做出响应，我们就会遇到问题。在这种情况下，我们真正想要的是类似 asyncio 的 `as_completed` 的东西。接下来，让我们看看如何使用 asyncio 与进程池执行器一起使用，以便我们能够解决这个问题。

## 6.3 使用 asyncio 与进程池执行器一起使用

我们已经看到了如何使用进程池来并发运行 CPU 密集型操作。这些进程池对于简单的用例来说很好，但 Python 在`concurrent.futures`模块中提供了对多进程进程池的抽象。此模块包含用于进程和线程的*executors*，这些 executors 可以单独使用，也可以与 asyncio 互操作。为了开始，我们将学习`ProcessPoolExecutor`的基础知识，它与`ProcessPool`类似。然后，我们将看到如何将其与 asyncio 集成，这样我们就可以使用其 API 函数的强大功能，例如`gather`。

### 6.3.1 介绍进程池执行器

Python 的进程池 API 与进程紧密耦合，但多进程是实现抢占式多任务处理的两种方法之一，另一种是多线程。如果我们需要轻松地更改处理并发的方式，无缝地在进程和线程之间切换怎么办？如果我们想要这样的设计，我们需要构建一个抽象，它包含将工作分配给一组资源的核心，而这些资源是进程、线程还是其他结构无关紧要。

`concurrent.futures`模块通过`Executor`抽象类为我们提供了这个抽象。这个类定义了两个用于异步运行工作的方法。第一个是`submit`，它将接受一个可调用对象并返回一个`Future`（注意，这与 asyncio futures 不同，但它是`concurrent.futures`模块的一部分）——这相当于我们在上一节中看到的`Pool.apply_async`方法。第二个是`map`。这个方法将接受一个可调用对象和一个函数参数列表，然后异步执行列表中的每个参数。它返回一个结果迭代器，类似于`asyncio.as_completed`，因为结果一旦完成就可用。`Executor`有两个具体实现：`ProcessPoolExecutor`和`ThreadPoolExecutor`。由于我们正在使用多个进程来处理 CPU 密集型工作，我们将重点关注`ProcessPoolExecutor`。在第七章中，我们将使用`ThreadPoolExecutor`来检查线程。为了了解`ProcessPoolExecutor`的工作原理，我们将使用一些小数字和一些大数字重用我们的计数示例，以展示结果是如何到来的。

列表 6.4 进程池执行器

```
import time
from concurrent.futures import ProcessPoolExecutor

def count(count_to: int) -> int:
    start = time.time()
    counter = 0
    while counter < count_to:
        counter = counter + 1
    end = time.time()
    print(f'Finished counting to {count_to} in {end - start}')
    return counter

if __name__ == "__main__":
    with ProcessPoolExecutor() as process_pool:
        numbers = [1, 3, 5, 22, 100000000]
        for result in process_pool.map(count, numbers):
            print(result)
```

与之前类似，我们在`context` `manager`中创建一个`ProcessPoolExecutor`。资源数量默认为机器的 CPU 核心数，就像进程池一样。然后我们使用`process_pool.map`和我们的`count`函数以及我们想要计数的数字列表。

当我们运行这个程序时，我们会看到，当我们用较小的数字调用`countdown`时，它们会很快完成并几乎立即打印出来。然而，使用`100000000`的调用将会花费更长的时间，并且会在几个较小的数字之后打印出来，给我们以下输出：

```
Finished counting down from 1 in 9.5367e-07
Finished counting down from 3 in 9.5367e-07
Finished counting down from 5 in 9.5367e-07
Finished counting down from 22 in 3.0994e-06
1
3
5
22
Finished counting down from 100000000 in 5.2097
100000000
```

虽然看起来这与 `asyncio.as_completed` 的效果相同，但迭代的顺序是基于我们传递给 `numbers` 列表的顺序确定的。这意味着如果 `100000000` 是我们的第一个数字，我们会在打印出其他更早完成的结果之前，一直等待这个调用完成。这意味着我们的响应性并不如 `asyncio.as_completed`。

### 6.3.2 使用 asyncio 事件循环的进程池执行器

现在我们已经了解了进程池执行器的基本工作原理，让我们看看如何将它们连接到 asyncio 的 `event` 循环中。这将使我们能够使用我们在第四章中学到的 API 函数，如 `gather` 和 `as_completed`，来管理多个进程。

使用 asyncio 创建进程池执行器与我们刚刚学到的没有区别；也就是说，我们在上下文管理器中创建一个。一旦我们有了池，我们就可以使用 asyncio 事件循环上的一个特殊方法 `run_in_executor`。这个方法将接受一个可调用对象和一个执行器（可以是线程池或进程池），并在池中运行那个可调用对象。然后它返回一个可等待对象，我们可以在 `await` 语句中使用它，或者将其传递给 API 函数，如 `gather`。

让我们使用进程池执行器实现我们之前的计数示例。我们将向执行器提交多个计数任务，并使用 `gather` 等待它们全部完成。`run_in_executor` 只接受一个可调用对象，不允许我们提供函数参数；因此，为了解决这个问题，我们将使用部分函数应用来构建不带参数的 countdown 调用。

什么是部分函数应用？

部分函数应用在 `functools` 模块中实现。部分应用接受一个接受一些参数的函数，并将其转换为一个接受较少参数的函数。它是通过“冻结”我们提供的某些参数来实现的。例如，我们的 count 函数接受一个参数。我们可以通过使用 `functools.partial` 并传递我们想要调用的参数来将其转换为一个不带参数的函数。如果我们想要有一个 `count(42)` 的调用，但传递没有参数，我们可以这样写 `call_with_42` `=` `functools.partial(count,` `42)`，然后我们可以调用它为 `call_with_42()`*.*

列表 6.5 使用 asyncio 的进程池执行器

```
import asyncio
from asyncio.events import AbstractEventLoop
from concurrent.futures import ProcessPoolExecutor
from functools import partial
from typing import List

def count(count_to: int) -> int:
    counter = 0
    while counter < count_to:
        counter = counter + 1
    return counter

async def main():
    with ProcessPoolExecutor() as process_pool:
        loop: AbstractEventLoop = asyncio.get_running_loop()              ❶
        nums = [1, 3, 5, 22, 100000000]
        calls: List[partial[int]] = [partial(count, num) for num in nums] ❷
        call_coros = []

        for call in calls:
            call_coros.append(loop.run_in_executor(process_pool, call))

        results = await asyncio.gather(*call_coros)                       ❸

        for result in results:
            print(result)

if __name__ == "__main__":
    asyncio.run(main())
```

❶ 为带有其参数的 countdown 创建一个部分应用函数。

❷ 将每个调用提交给进程池并将它追加到列表中。

❸ 等待所有结果完成。

我们首先创建一个进程池执行器，就像之前做的那样。一旦我们有了这个，我们就获取 asyncio 事件循环，因为 `run_in_executor` 是 `AbstractEventLoop` 上的一个方法。然后我们将 `nums` 中的每个数字部分应用到计数函数上，因为我们不能直接调用计数函数。一旦我们有了计数函数调用，我们就可以将它们提交给执行器。我们遍历这些调用，对每个部分应用的计数函数调用 `loop.run_in_executor`，并在 `call_coros` 中跟踪它返回的可等待对象。然后我们等待这个列表中的所有内容都完成，使用 `asyncio.gather`。

如果我们愿意，我们也可以使用 `asyncio.as_completed` 来获取子进程完成时的结果。这将解决我们之前在进程池的 `map` 方法中看到的问题，如果我们有一个耗时较长的任务。

我们现在已经看到了使用 asyncio 的进程池所需的所有内容。接下来，让我们看看如何通过多进程和 asyncio 提高实际问题的性能。

## 6.4 使用 asyncio 解决 MapReduce 问题

为了理解我们可以用 MapReduce 解决的问题类型，我们将介绍一个假设的现实世界问题。然后我们将使用这种理解来解决一个类似的问题，使用一个大型、免费可用的数据集。

回到第五章中我们关于电子商务店面示例，我们将假装我们的网站通过客户支持门户的 *问题和关注* 字段接收大量的文本数据。由于我们的网站很成功，这个客户反馈数据集的大小已经达到数个太字节，并且每天都在增长。

为了更好地理解我们的用户面临的一些常见问题，我们被要求找到这个数据集中最常用的单词。一个简单的解决方案是使用单个进程遍历每个评论并跟踪每个单词出现的次数。这将有效，但由于我们的数据量很大，按顺序处理可能需要很长时间。我们是否有更快的方法来处理这类问题？

这正是 MapReduce 可以解决的问题类型。MapReduce 编程模型通过首先将大型数据集划分为更小的块来解决问题。然后我们可以为这些更小的数据子集解决问题，而不是整个集合——这被称为 *映射*，因为我们“映射”我们的数据到部分结果。

一旦每个子集的问题得到解决，我们就可以将结果组合成一个最终答案。这一步被称为 *归约*，因为我们“归约”多个答案到一个。在大型文本数据集中计数单词频率是一个经典的 MapReduce 问题。如果我们有一个足够大的数据集，将其拆分为更小的块可以带来性能优势，因为每个映射操作可以并行运行，如图 6.1 所示。

![06-01](img/06-01.png)

图 6.1 一组大量数据被分割成分区，然后映射函数产生中间结果。这些中间结果被组合成一个结果。

类似于 Hadoop 和 Spark 这样的系统可以在计算机集群中执行 MapReduce 操作，以处理真正的大型数据集。然而，许多较小的负载可以在一台计算机上通过多进程处理。在本节中，我们将看到如何使用多进程实现 MapReduce 工作流程，以找出自 1500 年以来某些词在文献中出现的频率。

### 6.4.1 简单的 MapReduce 示例

为了完全理解 MapReduce 是如何工作的，让我们通过一个具体的例子来了解。假设我们有一个文件中的每一行都有文本数据。对于这个例子，我们将假设我们有四行需要处理：

```
I know what I know.
I know that I know.
I don’t know that much.
They don’t know much.
```

我们想计算每个不同的词在这个数据集中出现的次数。这个例子足够小，我们可以用简单的`for`循环来解决它，但让我们使用 MapReduce 模型来处理。

首先，我们需要将这个数据集划分为更小的块。为了简单起见，我们将较小的块定义为一行文本。接下来，我们需要定义映射操作。由于我们想要计算词频，我们将文本行按空格分割。这将得到字符串中每个单独单词的数组。然后我们可以遍历这个数组，在一个字典中跟踪文本行中的每个不同的单词。

最后，我们需要定义一个*reduce*操作。这个操作将从一个或多个 map 操作的结果中取出，并将它们组合成一个答案。在这个例子中，我们需要从 map 操作中取出两个字典，并将它们合并成一个。如果一个词同时存在于两个字典中，我们将它们的词频相加；如果不存在，我们将词频复制到结果字典中。一旦我们定义了这些操作，我们就可以运行我们的`map`操作对每一行文本，以及我们的`reduce`操作对 map 操作的结果的每一对进行。

列表 6.6 单线程 MapReduce

```
import functools
from typing import Dict

def map_frequency(text: str) -> Dict[str, int]:
    words = text.split(' ')
    frequencies = {}
    for word in words:
        if word in frequencies:
            frequencies[word] = frequencies[word] + 1           ❶
        else:
            frequencies[word] = 1                               ❷
    return frequencies

def merge_dictionaries(first: Dict[str, int],
                       second: Dict[str, int]) -> Dict[str, int]:
    merged = first
    for key in second:
        if key in merged:
            merged[key] = merged[key] + second[key]             ❸
        else:
            merged[key] = second[key]                           ❹
    return merged

lines = ["I know what I know",
         "I know that I know",
         "I don't know much",
         "They don't know much"]

mapped_results = [map_frequency(line) for line in lines]        ❺

for result in mapped_results:
    print(result)

print(functools.reduce(merge_dictionaries, mapped_results))     ❻
```

❶ 如果我们的频率字典中有这个词，将计数加一。

❷ 如果我们的频率字典中没有这个词，将其计数设置为 1。

❸ 如果这个词同时存在于两个字典中，合并频率计数。

❹ 如果这个词不在两个字典中，复制频率计数。

❺ 对于每一行文本，执行我们的 map 操作。

❻ 将所有中间频率计数合并成一个结果。

对于每一行文本，我们应用我们的`map`操作，得到每一行文本的频率计数。一旦我们有了这些映射的局部结果，我们就可以开始将它们组合起来。我们使用我们的合并函数`merge_dictionaries`以及`functools .reduce`函数。这将取我们的中间结果并将它们相加，得到以下输出：

```
Mapped results:
{'I': 2, 'know': 2, 'what': 1}
{'I': 2, 'know': 2, 'that': 1}
{'I': 1, "don't": 1, 'know': 1, 'much': 1}
{'They': 1, "don't": 1, 'know': 1, 'much': 1}

Final Result:
{'I': 5, 'know': 6, 'what': 1, 'that': 1, "don't": 2, 'much': 2, 'They': 1}
```

现在我们已经通过一个示例问题了解了 MapReduce 的基础，我们将看到如何将其应用于一个真实世界的数据集，其中多进程可以带来性能提升。

### 6.4.2 Google 图书 Ngram 数据集

我们需要一个足够大的数据集来处理，以便看到多进程 MapReduce 的好处。如果我们的数据集太小，我们将看不到 MapReduce 的好处，并且可能会因为管理进程的开销而看到性能下降。几个未压缩的数据集应该足以让我们展示有意义的性能提升。

这个 Google Books Ngram 数据集对于这个目的来说是一个足够大的数据集。为了理解这个数据集是什么，我们首先定义一下 n-gram 是什么。

*n-gram* 是自然语言处理中的一个概念，是从给定文本样本中提取的 N 个单词的短语。短语“the fast dog”有六个 n-gram。三个 1-gram 或 *unigrams*，每个都是一个单词（*the*、*fast* 和 *dog*），两个 2-grams 或 *digrams*（*the fast* 和 *fast dog*），以及一个 3-gram 或 *trigram*（*the fast dog*）。

Google Books Ngram 数据集是对超过 8,000,000 本书中的 n-gram 的扫描，追溯到 1500 年，占所有出版书籍的超过六分之一。它按年份分组统计了不同 n-gram 在文本中出现的次数。这个数据集包含从单语元到 5-gram 的所有内容，以制表符分隔格式。这个数据集的每一行都有一个 n-gram、它被看到的年份、它出现的次数以及它出现在多少本书中。让我们看看单词 *aardvark* 在单语元数据集中的前几个条目：

```
Aardvark   1822   2   1
Aardvark   1824   3   1
Aardvark   1827   10  7
```

这意味着在 1822 年，单词 *aardvark* 在一本书中出现了两次。然后，在 1827 年，单词 *aardvark* 在七本不同的书中出现了十次。数据集中有更多关于 *aardvark* 的条目（例如，2007 年 aardvark 出现了 1,200 次），展示了 aardvarks 在文学中多年的上升趋势。

为了这个示例，我们将统计以 *a* 开头的单词（单语元）的出现次数。这个数据集大约有 1.8 GB 的大小。我们将汇总自 1500 年以来每个单词在文献中出现的次数。我们将使用这些数据来回答问题：“自 1500 年以来，单词 *aardvark* 在文献中出现了多少次？”我们想要处理的相关文件可以在 [`storage.googleapis.com/books/ngrams/books/googlebooks-eng-all-1gram-20120701-a.gz`](https://storage.googleapis.com/books/ngrams/books/googlebooks-eng-all-1gram-20120701-a.gz) 或 [`mattfowler.io/data/googlebooks-eng-all-1gram-20120701-a.gz`](https://mattfowler.io/data/googlebooks-eng-all-1gram-20120701-a.gz) 下载。您也可以从 [`storage.googleapis.com/books/ngrams/books/datasetsv2.html`](http://storage.googleapis.com/books/ngrams/books/datasetsv2.html) 下载数据集的任何其他部分。

### 6.4.3 使用 asyncio 进行映射和归约

为了有一个比较的基准，让我们首先编写一个同步版本来统计单词的频率。然后我们将使用这个频率字典来回答问题：“自 1500 年以来，单词**aardvark**在文献中出现了多少次？”我们首先将数据集的全部内容加载到内存中。然后我们可以使用一个字典来跟踪单词到它们出现总时间的映射。对于文件中的每一行，如果那一行的单词在我们的字典中，我们就将字典中该单词的计数增加。如果不是，我们将那一行的单词和计数添加到字典中。

列表 6.7 计算以*开头单词的频率

```
import time

freqs = {}

with open('googlebooks-eng-all-1gram-20120701-a', encoding='utf-8') as f:
    lines = f.readlines()

    start = time.time()

    for line in lines:
        data = line.split('\t')
        word = data[0]
        count = int(data[2])
        if word in freqs:
            freqs[word] = freqs[word] + count
        else:
            freqs[word] = count

    end = time.time()
    print(f'{end-start:.4f}')
```

为了测试 CPU 密集型操作需要多长时间，我们将计时频率计数需要多长时间，而不会包括加载文件所需的时间。为了多进程成为一个可行的解决方案，我们需要在一个有足够 CPU 核心的机器上运行，以便使并行化值得付出努力。为了看到足够的收益，我们可能需要一个比大多数笔记本电脑都有更多 CPU 的机器。为了在这样的机器上进行测试，我们将使用亚马逊网络服务（AWS）上的大型弹性计算云（EC2）实例。

AWS 是由亚马逊运营的云计算服务。AWS 是一组云服务，使用户能够处理从文件存储到大规模机器学习任务的所有任务，而无需管理自己的物理服务器。提供的一项服务是 EC2。使用它，你可以在 AWS 上租用一个虚拟机来运行你想要的任何应用程序，指定你的虚拟机上需要多少 CPU 核心和内存。你可以在[`aws.amazon.com/ec2`](https://aws.amazon.com/ec2)了解更多关于 AWS 和 EC2 的信息。

我们将在 c5ad.8xlarge 实例上进行测试。在撰写本文时，这台机器有 32 个 CPU 核心、64GB 的 RAM 和一个固态硬盘，或 SSD。在这个实例上，列出 6.7 的脚本需要大约 76 秒。让我们看看我们是否可以通过多进程和 asyncio 做得更好。如果你在一台 CPU 核心数较少或其他资源较少的机器上运行这个程序，你的结果可能会有所不同。

我们的第一步是将我们的数据集分成更小的数据块。让我们定义一个分区生成器，它可以接受我们的大列表数据并获取任意大小的数据块。

```
def partition(data: List,
              chunk_size: int) -> List:
    for i in range(0, len(data), chunk_size):
        yield data[i:i + chunk_size]
```

我们可以使用这个分区生成器来创建长度为`chunk_size`的数据切片。我们将使用它来生成传递给我们的映射函数的数据，然后我们将并行运行这些函数。接下来，让我们定义我们的映射函数。这几乎与上一个示例中的映射函数相同，只是调整了一下以适应我们的数据集。

```
def map_frequencies(chunk: List[str]) -> Dict[str, int]:
    counter = {}
    for line in chunk:
        word, _, count, _ = line.split('\t')
        if counter.get(word):
            counter[word] = counter[word] + int(count)
        else:
            counter[word] = int(count)
    return counter
```

现在，我们将保持我们的归约操作，就像上一个示例中那样。我们现在有了所有需要的块来并行化我们的映射操作。我们将创建一个进程池，将数据分成块，并在池中的资源（“工作者”）上为每个分区运行`map_frequencies`。我们几乎有了所有需要的东西，但还有一个问题：我应该使用多大的分区大小？

对于这个问题没有简单的答案。一个经验法则是“金发姑娘方法”；也就是说，分区不应该太大或太小。分区大小不应该太小的原因是，当我们创建分区时，它们会被序列化（“腌制”）并发送到我们的工作进程，然后工作进程将它们反序列化。序列化和反序列化这些数据的过程可能会占用相当多的时间，如果我们过于频繁地这样做，会迅速消耗掉任何性能提升。例如，如果块大小为两个，这将是一个糟糕的选择，因为我们会有近 100 万次序列化和反序列化操作。

我们也不希望分区的大小太大；否则，我们可能无法充分利用我们机器的功率。例如，如果我们有 10 个 CPU 核心，但只创建了两个分区，我们就错过了八个可以并行运行工作负载的核心。

对于这个例子，我们将选择分区大小为 60,000，因为这个大小似乎为我们使用的 AWS 机器提供了合理的性能，基于基准测试。如果你考虑将这种方法用于你的数据处理任务，你需要测试几个不同的分区大小，以找到适合你的数据和运行机器的大小，或者开发一个启发式算法来确定正确的分区大小。现在我们可以使用进程池和事件循环的`run_in_executor`协程将这些部分组合在一起，以并行化我们的映射操作。

列表 6.8 使用进程池的并行 MapReduce

```
import asyncio
import concurrent.futures
import functools
import time
from typing import Dict, List

def partition(data: List,
              chunk_size: int) -> List:
    for i in range(0, len(data), chunk_size):
        yield data[i:i + chunk_size]

def map_frequencies(chunk: List[str]) -> Dict[str, int]:
    counter = {}
    for line in chunk:
        word, _, count, _ = line.split('\t')
        if counter.get(word):
            counter[word] = counter[word] + int(count)
        else:
            counter[word] = int(count)
    return counter

def merge_dictionaries(first: Dict[str, int],
                       second: Dict[str, int]) -> Dict[str, int]:
    merged = first
    for key in second:
        if key in merged:
            merged[key] = merged[key] + second[key]
        else:
            merged[key] = second[key]
    return merged

async def main(partition_size: int):
    with open('googlebooks-eng-all-1gram-20120701-a', encoding='utf-8') as f:
        contents = f.readlines()
        loop = asyncio.get_running_loop()
        tasks = []
        start = time.time()
        with concurrent.futures.ProcessPoolExecutor() as pool:
            for chunk in partition(contents, partition_size):
                tasks.append(loop.run_in_executor(pool, functools.partial(map_frequencies, chunk)))                  ❶

            intermediate_results = await asyncio.gather(*tasks)                                                      ❷
            final_result = functools.reduce(merge_dictionaries, intermediate_results)                                ❸

            print(f"Aardvark has appeared {final_result['Aardvark']} times.")

            end = time.time()
            print(f'MapReduce took: {(end - start):.4f} seconds')

if __name__ == "__main__":
    asyncio.run(main(partition_size=60000))
```

❶ 对于每个分区，在一个单独的进程中运行我们的映射操作。

❷ 等待所有映射操作完成。

❸ 将所有中间映射结果汇总成一个结果。

在`main`协程中，我们创建一个进程池并分区数据。对于每个分区，我们在一个单独的进程中启动`map_frequencies`函数。然后我们使用`asyncio.gather`等待所有中间字典完成。一旦所有映射操作完成，我们运行我们的归约操作以生成我们的结果。

在我们描述的实例上运行此代码，大约需要 18 秒完成，与我们的串行版本相比，速度有了显著提升。这对于不是很多额外的代码来说是一个相当不错的性能提升！你也可以尝试在一个具有更多 CPU 核心的机器上运行，看看你是否可以进一步提高这个算法的性能。

你可能会注意到，在这个实现中，我们仍然在我们的父进程中有一些可以并行化的 CPU 密集型工作。我们的归约操作需要处理成千上万的字典并将它们合并在一起。我们可以应用我们在原始数据集上使用的分区逻辑，将这些字典分成块，并在多个进程中合并它们。让我们编写一个新的`reduce`函数来完成这个任务。在这个函数中，我们将分区列表，并在工作进程中调用每个块的`reduce`。一旦完成，我们将继续分区和归约，直到只剩下一个字典。（在这个列表中，为了简洁，我们省略了分区、映射和合并函数。）

列表 6.9 并行化归约操作

```
import asyncio
import concurrent.futures
import functools
import time
from typing import Dict, List
from chapter_06.listing_6_8 import partition, merge_dictionaries, map_frequencies
async def reduce(loop, pool, counters, chunk_size) -> Dict[str, int]:
    chunks: List[List[Dict]] = list(partition(counters, chunk_size))   ❶
    reducers = []
    while len(chunks[0]) > 1:
        for chunk in chunks:
            reducer = functools.partial(functools.reduce,              ❷
                merge_dictionaries, chunk)                             ❷
            reducers.append(loop.run_in_executor(pool, reducer))
        reducer_chunks = await asyncio.gather(*reducers)               ❸
        chunks = list(partition(reducer_chunks, chunk_size))           ❹
        reducers.clear()
    return chunks[0][0]

async def main(partition_size: int):
    with open('googlebooks-eng-all-1gram-20120701-a', encoding='utf-8') as f:
        contents = f.readlines()
        loop = asyncio.get_running_loop()
        tasks = []
        with concurrent.futures.ProcessPoolExecutor() as pool:
            start = time.time()

            for chunk in partition(contents, partition_size):
                tasks.append(loop.run_in_executor(pool, functools.partial(map_frequencies, chunk)))

            intermediate_results = await asyncio.gather(*tasks)
            final_result = await reduce(loop, pool, intermediate_results, 500)

            print(f"Aardvark has appeared {final_result['Aardvark']} times.")

            end = time.time()
            print(f'MapReduce took: {(end - start):.4f} seconds')

if __name__ == "__main__":
    asyncio.run(main(partition_size=60000))
```

❶ 将字典分区成可并行处理的块。

❷ 将每个分区归约成一个单一的字典。

❸ 等待所有归约操作完成。

❹ 再次分区结果，并开始循环的新迭代。

如果我们运行这个并行化的`reduce`，我们可能会看到一些小的性能提升，或者根据你运行的机器，可能只有很小的提升。在这种情况下，将中间字典序列化并发送到子进程的开销将消耗掉并行运行节省的大部分时间。这种优化可能不会在很大程度上减轻这个问题，但是，如果我们的`reduce`操作更密集地使用 CPU，或者我们有一个更大的数据集，这种方法可以带来好处。

我们的多进程方法在性能上比同步方法有明显的优势，但现在还没有一种简单的方法来查看在任何给定时间我们完成了多少个映射操作。在同步版本中，我们只需要添加一个计数器，每处理一行就增加一次，就可以看到我们进展到了哪里。由于默认情况下多个进程不共享任何内存，我们如何创建一个计数器来跟踪我们的工作进度呢？

## 6.5 共享数据和锁

在第一章中，我们讨论了在多进程中，每个进程都有自己的内存，与其他进程分开。当我们需要跟踪共享状态时，这提出了一个挑战。那么，如果它们的内存空间都是独立的，我们如何在不同进程之间共享数据呢？

多进程支持一个称为**共享内存对象**的概念。共享内存对象是一块分配的内存，一组独立的进程可以访问。如图 6.2 所示，每个进程都可以根据需要读取和写入该内存空间。

![06-02](img/06-02.png)

图 6.2 一个父进程和两个子进程，它们共享内存

共享状态很复杂，如果实现不当，可能会导致难以重现的错误。一般来说，如果可能的话，最好避免共享状态。尽管如此，有时引入共享状态是必要的。其中一个例子是共享计数器。

要了解更多关于共享数据的信息，我们将使用上面的 MapReduce 示例，并记录我们完成了多少个 map 操作。然后我们将定期输出这个数字，以显示我们离用户有多远。

### 6.5.1 共享数据和竞争条件

多进程支持两种类型的共享数据：值和数组。*值*是一个单一值，例如整数或浮点数。*数组*是一组单一值。我们可以在内存中共享的数据类型受 Python 数组模块中定义的类型限制，该模块可在[`docs.python.org/3/library/array .html#module-array`](https://docs.python.org/3/library/array.html#module-array)找到。

要创建一个值或数组，我们首先需要使用数组模块中的 typecode，它只是一个字符。让我们创建两个共享的数据块——一个整数值和一个整型数组。然后我们将创建两个进程来并行地增加这些共享数据块。

列表 6.10 共享值和数组

```
from multiprocessing import Process, Value, Array

def increment_value(shared_int: Value):
    shared_int.value = shared_int.value + 1

def increment_array(shared_array: Array):
    for index, integer in enumerate(shared_array):
        shared_array[index] = integer + 1

if __name__ == '__main__':
    integer = Value('i', 0)
    integer_array = Array('i', [0, 0])

    procs = [Process(target=increment_value, args=(integer,)),
             Process(target=increment_array, args=(integer_array,))]

    [p.start() for p in procs]
    [p.join() for p in procs]

    print(integer.value)
    print(integer_array[:])
```

在前面的列表中，我们创建了两个进程——一个用于增加我们的共享整数值，另一个用于增加我们的共享数组中的每个元素。一旦我们的两个子进程完成，我们将打印出数据。

由于我们的两个数据块永远不会被不同的进程接触，这段代码运行良好。如果我们有多个进程修改相同的共享数据，这段代码还会继续工作吗？让我们通过创建两个进程来并行增加共享整数值来测试这一点。我们将反复在循环中运行此代码，以查看我们是否得到一致的结果。由于我们有两个进程，每个进程增加共享计数器一次，一旦进程完成，我们预计共享值始终为二。

列表 6.11 并行增加共享计数器

```
from multiprocessing import Process, Value

def increment_value(shared_int: Value):
    shared_int.value = shared_int.value + 1

if __name__ == '__main__':
    for _ in range(100):
        integer = Value('i', 0)
        procs = [Process(target=increment_value, args=(integer,)),
                 Process(target=increment_value, args=(integer,))]

        [p.start() for p in procs]
        [p.join() for p in procs]
        print(integer.value)
        assert(integer.value == 2)
```

虽然你将看到不同的输出，因为这个问题是非确定性的，但最终你应该看到结果并不总是 2。

```
2
2
2
Traceback (most recent call last):
  File "listing_6_11.py", line 17, in <module>
    assert(integer.value == 2)
AssertionError
1
```

有时我们的结果是 1！这是为什么？我们遇到的是所谓的*竞争条件*。当一组操作的输出依赖于哪个操作先完成时，就会发生竞争条件。你可以想象这些操作就像在相互竞赛；如果操作以正确的顺序赢得比赛，那么一切都会正常。如果它们以错误的顺序赢得比赛，就会产生奇怪的行为。

在我们的例子中，竞争发生在哪里？问题在于增加一个值涉及到读和写操作。要增加一个值，我们首先需要读取该值，然后加一，最后将结果写回内存。每个进程在共享数据中看到的值完全取决于它何时读取共享值。

如果进程按照以下顺序运行，一切都会正常，如图 6.3 所示。

在这个例子中，进程 1 在进程 2 读取之前增加值，并赢得了比赛。由于进程 2 是第二个完成的，这意味着它将看到正确的值一，并将其添加进去，产生正确的最终值。

![06-03](img/06-03.png)

图 6.3 成功避免竞争条件

如果在我们的虚拟竞争中出现平局怎么办？看看图 6.4。

![06-04](img/06-04.png)

图 6.4 竞争条件

在这个例子中，进程 1 和进程 2 都读取了初始值零。然后它们将该值增加至 1，并同时将其写回，从而产生了错误值。

你可能会问，“但我们的代码只有一行。为什么有两个操作！？”在底层，增加被写成了两个操作，这导致了这个问题。这使得它**非原子性**或**非线程安全**。这并不容易理解。关于哪些操作是原子的以及哪些操作是非原子的解释可以在[`mng.bz/5Kj4`](http://mng.bz/5Kj4)找到。

这类错误很棘手，因为它们往往难以重现。它们与正常错误不同，因为它们依赖于我们的操作系统运行事物的顺序，当我们使用多进程时，这是我们无法控制的。那么我们如何修复这个讨厌的 bug 呢？

### 6.5.2 使用锁进行同步

我们可以通过**同步**访问任何我们想要修改的共享数据来避免竞争条件。同步访问意味着什么？回顾我们的竞争示例，这意味着我们控制对任何共享数据的访问，以便我们完成的任何操作都能以合理的顺序完成竞争。如果我们处于两个操作之间可能发生平局的情况，我们明确阻止第二个操作运行，直到第一个完成，从而保证操作以一致的方式完成竞争。你可以想象这就像终点线处的裁判员，看到即将发生平局，告诉跑者，“等一下。一次一个！”并选择一个跑者等待，直到另一个跑者越过终点线。

同步访问共享数据的一种机制是**锁**，也称为**互斥锁**（简称**mutex**）。这些结构允许单个进程“锁定”一段代码，防止其他进程运行该代码。被锁定的代码段通常称为**临界区**。这意味着如果一个进程正在执行被锁定的代码，而第二个进程试图访问该代码，第二个进程将需要等待（被裁判员阻塞）直到第一个进程完成对锁定区的操作。

锁支持两种主要操作：**获取**和**释放**。当一个进程获取锁时，它保证它是唯一运行该代码段的进程。一旦需要同步访问的代码段完成，我们就释放锁。这允许其他进程获取锁并在临界区运行任何代码。如果一个进程试图运行被另一个进程锁定的代码，获取锁将阻塞，直到其他进程释放该锁。

重新审视我们的计数器竞态条件示例，并使用图 6.5，让我们可视化当两个进程几乎同时尝试获取锁时会发生什么。然后，让我们看看它是如何防止计数器得到错误值的。

![06-05](img/06-05.png)

图 6.5 显示，进程 2 在进程 1 释放锁之前无法读取共享数据。

在这个图中，进程 1 首先成功获取了锁，并读取并增加了共享数据。第二个进程尝试获取锁，但被阻塞，无法进一步执行，直到第一个进程释放锁。一旦第一个进程释放了锁，第二个进程就可以成功获取锁并增加共享数据。这防止了竞态条件，因为锁阻止了多个进程同时读取和写入共享数据。

那么，我们如何实现这种同步并共享我们的数据呢？多进程 API 实现者想到了这一点，并很好地包含了一个方法来获取值和数组的锁。要获取锁，我们调用`get_lock().acquire()`，要释放锁，我们调用`get_lock().release()`。使用列表 6.12，让我们将此应用于之前的示例以修复我们的错误。

列表 6.12 获取和释放锁

```
from multiprocessing import Process, Value

def increment_value(shared_int: Value):
    shared_int.get_lock().acquire()
    shared_int.value = shared_int.value + 1
    shared_int.get_lock().release()

if __name__ == '__main__':
    for _ in range(100):
        integer = Value('i', 0)
        procs = [Process(target=increment_value, args=(integer,)),
                 Process(target=increment_value, args=(integer,))]

        [p.start() for p in procs]
        [p.join() for p in procs]
        print(integer.value)
        assert (integer.value == 2)
```

当我们运行这段代码时，我们应该得到每个值都是`2`。我们解决了竞态条件！请注意，锁也是上下文管理器，为了清理我们的代码，我们可以使用`with`块来编写`increment_value`。这将自动为我们获取和释放锁：

```
def increment_value(shared_int: Value):
    with shared_int.get_lock():
        shared_int.value = shared_int.value + 1
```

注意，我们刚刚将并发代码强制变为顺序执行，这否定了并行运行的价值。这是一个重要的观察结果，也是并发中同步和共享数据的一般注意事项。为了避免竞态条件，我们必须在关键部分使我们的并行代码变为顺序执行。这可能会损害我们多进程代码的性能。必须小心只锁定绝对需要锁定的部分，以便应用程序的其他部分可以并发执行。当面对竞态条件错误时，很容易用锁保护所有代码。这将“修复”问题，但可能会降低应用程序的性能。

### 6.5.3 使用进程池共享数据

我们刚刚看到了如何在几个进程之间共享数据，那么我们如何将这个知识应用到进程池中呢？进程池的操作方式与手动创建进程略有不同，这给共享数据带来了挑战。为什么会有这样的问题？

当我们将任务提交给进程池时，它可能不会立即运行，因为池中的进程可能正忙于其他任务。进程池是如何处理这个问题的呢？在后台，进程池执行器保持一个任务队列来管理这个问题。当我们向进程池提交一个任务时，其参数会被序列化（序列化）并放入任务队列。然后，每个工作进程在准备好工作时从队列中请求一个任务。当一个工作进程从队列中拉取任务时，它会反序列化（反序列化）参数并开始执行任务。

根据定义，共享数据是在工作进程之间共享的。因此，将数据序列化和反序列化以在进程之间来回传递几乎没有意义。事实上，`Value` 和 `Array` 对象都不能被序列化，所以如果我们尝试像之前那样将共享数据作为函数的参数传递，我们会得到类似 `can’t pickle Value objects` 的错误。

为了处理这个问题，我们需要将我们的共享计数器放入一个全局变量中，并设法让我们的工作进程知道它。我们可以通过 *进程池初始化器* 来实现这一点。这些是在我们池中的每个进程启动时被调用的特殊函数。使用这个功能，我们可以创建对父进程创建的共享内存的引用。在创建进程池时，我们可以传递这个函数。为了了解这是如何工作的，让我们创建一个简单的例子，该例子增加一个计数器。

列表 6.13 初始化进程池

```
from concurrent.futures import ProcessPoolExecutor
import asyncio
from multiprocessing import Value

shared_counter: Value

def init(counter: Value):
    global shared_counter
    shared_counter = counter

def increment():
    with shared_counter.get_lock():
        shared_counter.value += 1

async def main():
    counter = Value('d', 0)
    with ProcessPoolExecutor(initializer=init,
                             initargs=(counter,)) as pool:                ❶
        await asyncio.get_running_loop().run_in_executor(pool, increment)
        print(counter.value)

if __name__ == "__main__":
    asyncio.run(main())
```

❶ 这告诉池为每个进程执行带有参数 `counter` 的 `init` 函数。

我们首先定义一个全局变量，`shared_counter`，它将包含我们创建的共享 `Value` 对象的引用。在我们的 `init` 函数中，我们接收一个 `Value` 并将 `shared_counter` 初始化为该值。然后，在主协程中，我们创建计数器并将其初始化为 0，接着在创建进程池时将我们的 `init` 函数和计数器传递给 `initializer` 和 `initargs` 参数。`init` 函数将为进程池创建的每个进程调用，正确地将我们的 `shared_counter` 初始化为主协程中创建的那个。

你可能会问，“为什么我们需要费这么大的力气？我们难道不能直接将全局变量 `shared_counter:` `Value` `=` `Value('d',` `0)` 初始化，而不是让它为空吗？”我们不能这样做的原因是，每当创建一个进程时，创建它的脚本都会再次运行，针对每个进程。这意味着每个启动的进程都会执行 `shared_counter:` `Value` `=` `Value('d',` `0)`，这意味着如果我们有 100 个进程，我们会得到 100 个 `shared_counter` 值，每个都设置为 0，从而导致一些奇怪的行为。

现在我们知道了如何使用进程池正确地初始化共享数据，让我们看看如何将此应用于我们的 MapReduce 应用程序。我们将创建一个共享计数器，每次 map 操作完成时我们将增加它。我们还将创建一个`progress` `reporter1`任务，它将在后台运行，并且每秒将我们的进度输出到控制台。在这个例子中，我们将导入一些关于分区和减少的代码，以避免重复。

列表 6.14 跟踪 map 操作进度

```
from concurrent.futures import ProcessPoolExecutor
import functools
import asyncio
from multiprocessing import Value
from typing import List, Dict
from chapter_06.listing_6_8 import partition, merge_dictionaries

map_progress: Value

def init(progress: Value):
    global map_progress
    map_progress = progress

def map_frequencies(chunk: List[str]) -> Dict[str, int]:
    counter = {}
    for line in chunk:
        word, _, count, _ = line.split('\t')
        if counter.get(word):
            counter[word] = counter[word] + int(count)
        else:
            counter[word] = int(count)

    with map_progress.get_lock():
        map_progress.value += 1

    return counter

async def progress_reporter(total_partitions: int):
    while map_progress.value < total_partitions:
        print(f'Finished {map_progress.value}/{total_partitions} map operations')
        await asyncio.sleep(1)

async def main(partiton_size: int):
    global map_progress

    with open('googlebooks-eng-all-1gram-20120701-a', encoding='utf-8') as f:
        contents = f.readlines()
        loop = asyncio.get_running_loop()
        tasks = []
        map_progress = Value('i', 0)

        with ProcessPoolExecutor(initializer=init,
                                 initargs=(map_progress,)) as pool:
            total_partitions = len(contents) // partiton_size
            reporter = asyncio.create_task(progress_reporter(total_partitions))

            for chunk in partition(contents, partiton_size):
                tasks.append(loop.run_in_executor(pool, functools.partial(map_frequencies, chunk)))

            counters = await asyncio.gather(*tasks)

            await reporter

            final_result = functools.reduce(merge_dictionaries, counters)

            print(f"Aardvark has appeared {final_result['Aardvark']} times.")

if __name__ == "__main__":
    asyncio.run(main(partiton_size=60000))
```

与我们的原始 MapReduce 实现相比，主要的变化（除了初始化共享计数器之外）是在我们的`map_frequencies`函数内部。一旦我们完成了对那个块中所有单词的计数，我们就获取共享计数器的锁并增加它。我们还添加了一个`progress_reporter`协程，它将在后台运行，并且每秒报告我们完成了多少工作。运行此程序时，你应该会看到类似以下输出的内容：

```
Finished 17/1443 map operations
Finished 144/1443 map operations
Finished 281/1443 map operations
Finished 419/1443 map operations
Finished 560/1443 map operations
Finished 701/1443 map operations
Finished 839/1443 map operations
Finished 976/1443 map operations
Finished 1099/1443 map operations
Finished 1230/1443 map operations
Finished 1353/1443 map operations
Aardvark has appeared 15209 times.
```

我们现在知道如何使用异步 IO 来提高 CPU 密集型工作的性能。如果我们有一个同时包含大量 CPU 密集型和 I/O 密集型操作的工作负载会发生什么？我们可以使用多进程，但有没有一种方法可以结合多进程和单线程并发模型的思想来进一步提高性能？

## 6.6 多进程，多事件循环

虽然多进程主要用于 CPU 密集型任务，但它也可以为 I/O 密集型工作负载带来好处。让我们以在前一章列表 5.8 中运行多个 SQL 查询并发的例子为例。我们能否使用多进程进一步提高其性能？让我们看看它在单核上的 CPU 使用率图，如图 6.6 所示。

![06-06](img/06-06.png)

图 6.6 列表 5.8 中代码的 CPU 利用率图

虽然这段代码主要是在对数据库进行 I/O 密集型查询，但仍然有相当数量的 CPU 利用率。为什么会出现这种情况？在这个例子中，有工作正在进行以处理我们从 Postgres 获取的原始结果，这导致了更高的 CPU 利用率。由于我们是单线程的，当这个 CPU 密集型工作正在进行时，我们的事件循环无法处理其他查询的结果。这可能导致吞吐量问题。如果我们并发地发出 10,000 个 SQL 查询，但我们一次只能处理一个结果，我们可能会积累大量的查询结果等待处理。

我们能否通过使用多进程来提高我们的吞吐量？使用多进程，每个进程都有自己的线程和自己的 Python 解释器。这为我们提供了在每个进程池中的每个进程中创建一个事件循环的机会。在这种模型下，我们可以将我们的查询分布到多个进程中。如图 6.7 所示，这将分散多个进程的 CPU 负载。

![06-07](img/06-07.png)

图 6.7 父进程创建进程池。然后父进程创建具有各自事件循环的工作进程。

虽然这不会增加我们的 I/O 吞吐量，但它会增加我们一次可以处理的查询结果数量。这将提高我们应用程序的整体吞吐量。让我们以列表 5.7 的例子为例，使用它来创建这个架构，如列表 6.15 所示。

列表 6.15 每个进程一个事件循环

```
import asyncio
import asyncpg
from util import async_timed
from typing import List, Dict
from concurrent.futures.process import ProcessPoolExecutor

product_query = \
    """
SELECT
p.product_id,
p.product_name,
p.brand_id,
s.sku_id,
pc.product_color_name,
ps.product_size_name
FROM product as p
JOIN sku as s on s.product_id = p.product_id
JOIN product_color as pc on pc.product_color_id = s.product_color_id
JOIN product_size as ps on ps.product_size_id = s.product_size_id
WHERE p.product_id = 100"""

async def query_product(pool):
    async with pool.acquire() as connection:
        return await connection.fetchrow(product_query)

@async_timed()
async def query_products_concurrently(pool, queries):
    queries = [query_product(pool) for _ in range(queries)]
    return await asyncio.gather(*queries)

def run_in_new_loop(num_queries: int) -> List[Dict]:
    async def run_queries():
        async with asyncpg.create_pool(host='127.0.0.1',
                                       port=5432,
                                       user='postgres',
                                       password='password',
                                       database='products',
                                       min_size=6,
                                       max_size=6) as pool:
            return await query_products_concurrently(pool, num_queries)

    results = [dict(result) for result in asyncio.run(run_queries())]                  ❶
    return results

@async_timed()
async def main():
    loop = asyncio.get_running_loop()
    pool = ProcessPoolExecutor()
    tasks = [loop.run_in_executor(pool, run_in_new_loop, 10000) for _ in range(5)]     ❷
    all_results = await asyncio.gather(*tasks)                                         ❸
    total_queries = sum([len(result) for result in all_results])
    print(f'Retrieved {total_queries} products the product database.')

if __name__ == "__main__":
    asyncio.run(main())
```

❶ 在新的事件循环中运行查询，并将它们转换为字典。

❷ 创建五个进程，每个进程都有自己的事件循环来运行查询。

❸ 等待所有查询结果完成。

我们创建了一个新函数：`run_in_new_loop`。这个函数有一个内部的协程，`run_queries`，它创建一个连接池并并发运行我们指定的查询数量。然后我们使用 `asyncio.run` 调用 `run_queries`，它创建一个新的事件循环并运行协程。

这里需要注意的一点是我们将结果转换为字典，因为 asyncpg 记录对象无法被序列化。将它们转换为可序列化的数据结构确保我们可以将结果发送回父进程。

在我们的主协程中，我们创建了一个进程池并调用了五次 `run_in_new_loop`。这将并发启动 50,000 个查询——每个进程 10,000 个。当你运行这个程序时，你应该会看到快速启动五个进程，然后每个进程大约在同一时间完成。整个应用程序的运行时间应该略长于最慢的进程。在八核机器上运行此脚本时，它大约在 13 秒内完成。回到第五章的先前的例子，我们大约在 6 秒内进行了 10,000 个查询。这个输出意味着我们每秒可以处理大约 1,666 个查询。使用多进程和多事件循环方法，我们在 13 秒内完成了 50,000 个查询，或者大约每秒 3,800 个查询，吞吐量翻了一倍多。

## 摘要

+   我们已经学会了如何在进程池中并行运行多个 Python 函数。

+   我们已经学会了如何创建进程池执行器并在并行中运行 Python 函数。进程池执行器允许我们使用 asyncio API 方法，如 `gather`，来并发运行多个进程并等待结果。

+   我们已经学会了如何使用进程池和 asyncio 解决 MapReduce 问题。这个工作流程不仅适用于 MapReduce，还可以用于任何我们可以将其拆分为多个更小块的 CPU 密集型工作。

+   我们已经学会了如何在多个进程之间共享状态。这使我们能够跟踪与启动的子进程相关的数据，例如状态计数器。

+   我们已经学会了如何通过使用锁来避免竞态条件。竞态条件发生在多个进程试图几乎同时访问数据时，可能导致难以复现的故障。

+   我们已经学会了如何通过为每个进程创建一个事件循环来使用多进程来扩展 asyncio 的功能。这有可能提高具有 CPU 密集型和 I/O 密集型工作混合的工作负载的性能。
