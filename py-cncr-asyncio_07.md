# 7 使用线程处理阻塞工作

本章涵盖了

+   检查多线程库

+   创建线程池以处理阻塞 I/O

+   使用 `async` 和 `await` 管理线程

+   使用线程池处理阻塞 I/O 库

+   使用线程处理共享数据和锁定

+   在线程中处理 CPU 密集型工作

当从头开始开发一个新的 I/O 密集型应用程序时，asyncio 可能是一个自然的技术选择。从一开始，你就可以使用与 asyncio 兼容的非阻塞库，例如 asyncpg 和 aiohttp，开始开发。然而，绿色字段（缺乏先前工作强加的约束的项目）开发是一种许多软件开发者没有的奢侈。我们的大部分工作可能是使用阻塞 I/O 库管理现有代码，例如 HTTP 请求的 requests，Postgres 数据库的 psycopg，或任何数量的阻塞库。我们可能还处于一个没有 asyncio 兼容库的情况。在这些情况下，有没有一种方法可以在使用 asyncio API 的同时获得并发性能的提升？

*多线程* 是这个问题的解决方案。由于阻塞 I/O 释放了全局解释器锁，这使我们在不同的线程中并发运行 I/O 成为可能。与 multiprocessing 库类似，asyncio 提供了一种让我们利用线程池的方法，这样我们就可以在仍然使用 asyncio API（如 `gather` 和 `wait`）的同时获得线程的优势。

在本章中，我们将学习如何使用 asyncio 进行多线程，以在线程中运行阻塞 API，如 requests。此外，我们还将学习如何同步共享数据，就像我们在上一章中所做的那样，并探讨更高级的锁定主题，如 *可重入锁* 和 *死锁*。我们还将看到如何通过构建响应式 GUI 来结合 asyncio 和同步代码，以运行 HTTP 压力测试。最后，我们将探讨一些可以使用线程进行 CPU 密集型工作的例外情况。

## 7.1 介绍 threading 模块

Python 允许开发者通过 threading 模块创建和管理线程。此模块公开了 `Thread` 类，当实例化时，接受一个在单独线程中运行的函数。Python 解释器在进程内以单线程方式运行，这意味着即使我们在多个线程中运行代码，一次也只有一个 Python 字节码可以运行。全局解释器锁将只允许一次一个线程执行代码。

这似乎表明 Python 限制了我们对多线程的使用优势，但实际上有一些情况下会释放全局解释器锁，其中最主要的是在 I/O 操作期间。Python 在这种情况下可以释放 GIL，因为底层 Python 正在调用操作系统级别的调用以执行 I/O。这些系统调用在 Python 解释器之外，意味着在我们等待 I/O 完成时不需要运行任何 Python 字节码。

为了更好地了解如何在阻塞 I/O 的上下文中创建和运行线程，我们将回顾第三章中的回显服务器示例。回想一下，为了处理多个连接，我们需要将套接字切换到非阻塞模式，并使用`select`模块来监视套接字上的事件。如果我们正在处理一个不支持非阻塞套接字的遗留代码库，我们还能构建一个可以同时处理多个客户端的回显服务器吗？

由于套接字的`recv`和`sendall`是 I/O 绑定方法，因此它们会释放 GIL，我们应该能够在不同的线程中并发运行它们。这意味着我们可以为每个已连接的客户端创建一个线程，并在该线程中读取和写入数据。这种模式是 Apache 等 Web 服务器中常见的范式，称为*线程-连接*模式。让我们通过在主线程中等待连接，然后为每个连接的客户端创建一个回显线程来尝试这个想法。

列表 7.1 多线程回显服务器

```
from threading import Thread
import socket

def echo(client: socket):
    while True:
        data = client.recv(2048)
        print(f'Received {data}, sending!')
        client.sendall(data)

with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(('127.0.0.1', 8000))
    server.listen()
    while True:
        connection, _ = server.accept()                     ❶
        thread = Thread(target=echo, args=(connection,))    ❷
        thread.start()                                      ❸
```

❶ 阻塞等待客户端连接。

❷ 一旦客户端连接，创建一个线程来运行我们的回显函数。

❸ 启动线程。

在前面的列表中，我们进入一个无限循环，监听服务器套接字上的连接。一旦我们有一个客户端连接，我们创建一个新的线程来运行我们的`echo`函数。我们向线程提供一个`target`，即我们想要运行的`echo`函数，以及`args`，它是一个传递给`echo`的参数元组。这意味着我们将在我们的线程中调用`echo(connection)`。然后，我们启动线程并再次循环，等待第二个连接。同时，在我们创建的线程中，我们无限循环地监听来自客户端的数据，并且当我们有数据时，我们将它回显。

你应该能够同时连接任意数量的 telnet 客户端，并且消息能够正确地回显。由于每个`recv`和`sendall`操作都在每个客户端的单独线程中运行，因此这些操作永远不会相互阻塞；它们只会阻塞它们运行的线程。

这解决了多个客户端无法同时使用阻塞套接字连接的问题，尽管这种方法有一些特定于线程的问题。如果我们尝试在客户端连接时使用 CTRL-C 来终止此进程，会发生什么？我们的应用程序是否会干净地关闭我们创建的线程？

结果表明，事情并没有那么干净地关闭。如果你终止应用程序，你应该在`server.accept()`上看到抛出的`KeyboardInterrupt`异常，但你的应用程序将挂起，因为后台线程将保持程序运行。此外，任何已连接的客户端仍然能够发送和接收消息！

不幸的是，Python 中用户创建的线程不会接收到`KeyboardInterrupt`异常；只有主线程会接收到它们。这意味着我们的线程将继续运行，愉快地读取客户端数据，并阻止我们的应用程序退出。

有几种处理这种问题的方法；具体来说，我们可以使用所谓的 *守护线程*（发音为 *demon*），或者我们可以想出我们自己的取消或“中断”正在运行的线程的方法。守护线程是用于长时间运行的后台任务的特殊线程。这些线程不会阻止应用程序关闭。事实上，当只有守护线程在运行时，应用程序将自动关闭。由于 Python 的主线程不是守护线程，这意味着如果我们使所有我们的连接线程成为守护线程，我们的应用程序将在 `KeyboardInterrupt` 时终止。将我们的代码从列表 7.1 修改为使用守护线程很容易；我们只需要在运行 `thread.start()` 之前将 `thread.daemon` 设置为 `True`。一旦我们做出这个改变，我们的应用程序将在 CTRL-C 时正确终止。

这种方法的缺点是我们没有方法在线程停止时运行任何清理或关闭逻辑，因为守护线程会突然终止。假设我们在关闭时想要向每个客户端写入服务器正在关闭的消息。我们有没有方法让某种类型的异常中断我们的线程并干净地关闭套接字？如果我们调用套接字的 `shutdown` 方法，任何现有的 `recv` 调用将返回 `zero`，而 `sendall` 将引发异常。如果我们从主线程调用 `shutdown`，这将具有中断正在阻塞 `recv` 或 `sendall` 调用的客户端线程的效果。然后我们可以在客户端线程中处理这个异常并执行我们想要的任何清理逻辑。

要做到这一点，我们将以不同于之前的方式创建线程，通过子类化 `Thread` 类本身。这将使我们能够定义自己的线程，其中包含一个 `cancel` 方法，在其中我们可以关闭客户端套接字。然后，我们的 `recv` 和 `sendall` 调用将被中断，允许我们退出 `while` 循环并关闭线程。

`Thread` 类有一个可以重写的 `run` 方法。当我们对 `Thread` 进行子类化时，我们使用我们想要线程在启动时运行的代码来实现这个方法。在我们的例子中，这是 `recv` 和 `sendall` 的回声循环。

列表 7.2 通过子类化线程类实现干净的关闭

```
from threading import Thread
import socket

class ClientEchoThread(Thread):

    def __init__(self, client):
        super().__init__()
        self.client = client

    def run(self):
        try:
            while True:
                data = self.client.recv(2048)
                if not data:                                              ❶
                    raise BrokenPipeError('Connection closed!')
                print(f'Received {data}, sending!')
                self.client.sendall(data)
        except OSError as e:                                              ❷
            print(f'Thread interrupted by {e} exception, shutting down!')

    def close(self):
        if self.is_alive():                                               ❸
            self.client.sendall(bytes('Shutting down!', encoding='utf-8'))
            self.client.shutdown(socket.SHUT_RDWR)                        ❹

with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as server:
    server.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server.bind(('127.0.0.1', 8000))
    server.listen()
    connection_threads = []
    try:
        while True:
            connection, addr = server.accept()
            thread = ClientEchoThread(connection)
            connection_threads.append(thread)
            thread.start()
    except KeyboardInterrupt:
        print('Shutting down!')
        [thread.close() for thread in connection_threads]                 ❺
```

❶ 如果没有数据，则引发异常。这发生在客户端关闭连接或连接被关闭时。

❷ 当我们遇到异常时，退出 `run` 方法。这将终止线程。

❸ 如果线程正在运行，则关闭连接；如果客户端关闭了连接，线程可能不会运行。

❹ 关闭客户端连接的读写。

❺ 在键盘中断时，调用我们线程的 `close` 方法来关闭每个客户端连接。

我们首先创建了一个新的类`ClientEchoThread`，该类从`Thread`继承。这个类用我们的原始`echo`函数中的代码覆盖了`run`方法，但做了一些修改。首先，我们将一切包裹在一个`try` `catch`块中，并拦截`OSError`异常。这种异常在关闭客户端套接字时由`sendall`等方法抛出。我们还检查`recv`的数据是否为`0`。这发生在两种情况下：如果客户端关闭了连接（例如，有人退出 telnet）或者当我们自己关闭客户端连接时。在这种情况下，我们自行抛出一个`BrokenPipeError`（`OSError`的子类），执行异常块中的打印语句，并退出`run`方法，这将关闭线程。

我们还在我们的`ClientEchoThread`类上定义了一个`close`方法。该方法首先检查线程是否存活，然后再关闭客户端连接。线程“存活”意味着什么，为什么我们需要这样做？如果线程的`run`方法正在执行，则线程是存活的；在这种情况下，如果我们的`run`方法没有抛出任何异常，则这是真的。我们需要这个检查，因为客户端本身可能已经关闭了连接，在我们调用`close`之前，在`run`方法中引发了`BrokenPipeError`异常。这意味着调用`sendall`会导致异常，因为连接已不再有效。

最后，在我们的主循环中，该循环监听新的传入连接，我们拦截`KeyboardInterrupt`异常。一旦我们捕获到异常，我们就在我们创建的每个线程上调用`close`方法。这会向客户端发送消息，假设连接仍然活跃，并关闭连接。

总体来说，在 Python 中取消正在运行的线程，在一般情况下，是一个棘手的问题，并且取决于你试图处理的特定关闭情况。你需要特别注意确保你的线程不会阻止应用程序退出，并找出在哪里放置适当的中断点以退出线程。

我们现在已经看到了几种手动管理线程的方法，创建一个带有`target`函数的线程对象，以及通过继承`Thread`并覆盖`run`方法。现在我们了解了线程的基础知识，让我们看看如何使用它们与 asyncio 一起工作，以使用流行的阻塞库。

## 7.2 使用 asyncio 中的线程

我们现在知道了如何创建和管理多个线程来处理阻塞工作。这种方法的缺点是我们必须单独创建并跟踪线程。我们希望能够使用我们学到的所有基于 asyncio 的 API 来等待线程的结果，而无需自己管理它们。就像第六章中的进程池一样，我们可以使用*线程池*以这种方式管理线程。在本节中，我们将介绍一个流行的阻塞 HTTP 客户端库，并看看如何使用 asyncio 中的线程来并发运行 Web 请求。

### 7.2.1 介绍 requests 库

`*requests 库*` 是一个流行的 Python HTTP 客户端库，自称是“为人类设计的 HTTP”。您可以在 [`requests.readthedocs.io/en/master/`](https://requests.readthedocs.io/en/master/) 查看该库的最新文档。使用它，您可以像使用 aiohttp 一样向 Web 服务器发送 HTTP 请求。我们将使用最新版本（截至本文撰写时，版本 2.24.0）。您可以通过运行以下 `pip` 命令来安装此库：

```
pip install -Iv requests==2.24.0
```

安装库后，我们就可以开始进行一些基本的 HTTP 请求了。让我们先向 example.com 发送几个请求，以获取状态码，就像我们之前使用 aiohttp 一样。

列表 7.3 requests 的基本用法

```
import requests

def get_status_code(url: str) -> int:
    response = requests.get(url)
    return response.status_code

url = 'https:// www .example .com'
print(get_status_code(url))
print(get_status_code(url))
```

上述列表执行了两个 `HTTP` `GET` 请求。运行此代码，你应该看到两个 `200` 输出。我们没有在这里创建 HTTP 会话，就像我们使用 aiohttp 一样，但该库根据需要支持此功能，以在不同请求之间保持 cookie 的持久性。

`requests` 库是阻塞的，这意味着每次调用 `requests.get` 都会阻止任何线程执行其他 Python 代码，直到请求完成。这对我们在 asyncio 中使用此库的方式有影响。如果我们尝试在协程或任务中使用此库，它将阻塞整个事件循环，直到请求完成。如果我们有一个需要 2 秒的 HTTP 请求，我们的应用程序除了等待这 2 秒之外，什么都不能做。为了正确地使用此库与 asyncio 一起，我们必须在线程中运行这些阻塞操作。

### 7.2.2 介绍线程池执行器

与进程池执行器类似，`concurrent.futures` 库提供了一个名为 `ThreadPoolExecutor` 的 `Executor` 抽象类的实现，用于与线程一起工作。与进程池不同，线程池执行器会创建并维护一个线程池，我们可以将工作提交给这个线程池。

虽然进程池默认会为机器上每个可用的 CPU 核心创建一个工作进程，但确定要创建多少个工作线程要复杂一些。内部，默认线程数的公式是`min(32, os.cpu_count() + 4)`。这导致工作线程的最大（上限）值为 32，最小（下限）值为 5。上限设置为 32 是为了避免在拥有大量 CPU 核心的机器上创建出人意料的线程数量（记住，线程的创建和维护成本较高）。下限设置为 5 是因为在较小的 1-2 核心机器上，仅启动几个线程不太可能显著提高性能。对于 I/O 密集型工作，通常有道理创建比可用 CPU 更多的线程。例如，在 8 核心机器上，上述公式意味着我们将创建 12 个线程。虽然只有 8 个线程可以并发运行，但我们可以有其他线程暂停等待 I/O 完成，让操作系统在 I/O 完成后恢复它们。

让我们将 7.3 列表中的示例修改为使用线程池并发运行 1,000 个 HTTP 请求。我们将计时结果以了解其好处。

列表 7.4 使用线程池运行请求

```
import time
import requests
from concurrent.futures import ThreadPoolExecutor

def get_status_code(url: str) -> int:
    response = requests.get(url)
    return response.status_code

start = time.time()

with ThreadPoolExecutor() as pool:
    urls = ['https:// www .example .com' for _ in range(1000)]
    results = pool.map(get_status_code, urls)
    for result in results:
        print(result)

end = time.time()

print(f'finished requests in {end - start:.4f} second(s)')
```

在具有快速互联网连接的 8 核心机器上，此代码可以在默认线程数的情况下以 8-9 秒的时间执行。很容易将此同步编写出来，通过做一些事情来理解线程的影响，如下所示：

```
start = time.time()

urls = ['https:// www .example .com' for _ in range(1000)]

for url in urls:
    print(get_status_code(url))

end = time.time()

print(f'finished requests in {end - start:.4f} second(s)')
```

运行此代码可能需要超过 100 秒！这使得我们的线程代码比同步代码快 10 多倍，给我们带来了相当大的性能提升。

虽然这显然是一个改进，但你可能还记得在第四章中关于 aiohttp 的内容，我们能够在不到 1 秒的时间内并发发送 1,000 个请求。为什么这比我们的线程版本慢这么多？记住，我们的最大工作线程数限制为 32（即 CPU 数量加 4），这意味着默认情况下我们只能并发运行最多 32 个请求。我们可以在创建线程池时传递`max_workers=1000`来尝试解决这个问题，如下所示：

```
with ThreadPoolExecutor(max_workers=1000) as pool:
    urls = ['https:// www .example .com' for _ in range(1000)]
    results = pool.map(get_status_code, urls)
    for result in results:
        print(result)
```

这种方法可以带来一些改进，因为我们现在为每个请求都分配了一个线程。然而，这仍然远远达不到我们基于协程的代码的效果。这是因为线程与资源开销相关。线程在操作系统级别创建，其创建成本比协程高。此外，线程在操作系统级别还有上下文切换的成本。当发生上下文切换时，保存和恢复线程状态会消耗一些使用线程获得的成绩。

当你确定要为特定问题使用多少线程时，最好从小规模开始（CPU 核心数加上几个作为起始点），进行测试，并对其进行基准测试，逐渐增加线程数。你通常会找到一个“最佳点”，在此之后，运行时间将趋于平稳，甚至可能下降，无论你添加多少线程。这个最佳点通常相对于你想要发起的请求数量来说是一个相当低的数字（为了说明，为 1,000 个请求创建 1,000 个线程可能并不是资源利用的最佳方式）。

### 7.2.3 使用 asyncio 的线程池执行器

使用线程池执行器与 asyncio 事件循环并没有太大的不同，这得益于我们有一个抽象的`Executor`基类，我们可以通过只更改一行代码来使用相同的代码运行线程或进程。让我们修改我们的示例，将运行 1,000 个 HTTP 请求的例子改为使用`asyncio.gather`而不是`pool.map`。

列表 7.5 使用线程池执行器与 asyncio

```
import functools
import requests
import asyncio
from concurrent.futures import ThreadPoolExecutor
from util import async_timed

def get_status_code(url: str) -> int:
    response = requests.get(url)
    return response.status_code

@async_timed()
async def main():
    loop = asyncio.get_running_loop()
    with ThreadPoolExecutor() as pool:
        urls = ['https:// www .example .com' for _ in range(1000)]
        tasks = [loop.run_in_executor(pool, functools.partial(get_status_code, url)) for url in urls]
        results = await asyncio.gather(*tasks)
        print(results)

asyncio.run(main())
```

我们创建线程池的方式与之前相同，但不是使用`map`，而是通过调用`loop.run_in_executor`来调用我们的`get_status_code`函数，创建一个任务列表。一旦我们有了任务列表，我们就可以使用`asyncio.gather`或我们之前学到的其他 asyncio API 来等待它们完成。

在内部，`loop.run_in_executor`调用线程池执行器的`submit`方法。这将把每个我们传递进去的函数放入队列中。池中的工作线程然后从队列中取出，运行每个工作项直到完成。这种方法在使用没有 asyncio 的池时并不会带来任何性能上的好处，但当我们等待`await` `asyncio.gather`完成时，其他代码可以运行。

### 7.2.4 默认执行器

阅读 asyncio 文档时，你可能注意到`run_in_executor`方法的`executor`参数可以是`None`。在这种情况下，`run_in_executor`将使用事件循环的*默认执行器*。什么是默认执行器？可以将其视为适用于整个应用程序的可重用单例执行器。默认执行器将始终默认为`ThreadPoolExecutor`，除非我们使用`loop.set_default_executor`方法设置一个自定义的执行器。这意味着我们可以简化列表 7.5 中的代码，如下所示。

列表 7.6 使用默认执行器

```
import functools
import requests
import asyncio
from util import async_timed

def get_status_code(url: str) -> int:
    response = requests.get(url)
    return response.status_code

@async_timed()
async def main():
    loop = asyncio.get_running_loop()
    urls = ['https:// www .example .com' for _ in range(1000)]
    tasks = [loop.run_in_executor(None, functools.partial(get_status_code, url)) for url in urls]
    results = await asyncio.gather(*tasks)
    print(results)

asyncio.run(main())
```

在前面的列表中，我们消除了创建自己的`ThreadPoolExecutor`并在上下文管理器中使用它，就像我们之前做的那样，相反，我们将`None`作为执行器传入。第一次调用`run_in_executor`时，asyncio 为我们创建并缓存了一个默认的线程池执行器。随后的每次调用`run_in_executor`都会重用之前创建的默认执行器，这意味着执行器随后对事件循环全局有效。此池的关闭方式也与之前不同。之前，我们创建的线程池执行器在我们退出上下文管理器的`with`块时关闭。当使用默认执行器时，它不会关闭，直到事件循环关闭，这通常发生在我们的应用程序完成时。当我们想使用线程时使用默认线程池执行器简化了事情，但我们能否使这更加简单？

在 Python 3.9 中，引入了`asyncio.to_thread`协程，以进一步简化将工作放在默认线程池执行器上。它接受一个要在线程中运行的函数以及传递给该函数的参数集。之前，我们必须使用`functools.partial`来传递参数，这使得我们的代码更加简洁。然后，它在默认线程池执行器和当前运行的事件循环中运行该函数及其参数。这使得我们可以进一步简化我们的线程代码。使用`to_thread`协程消除了使用`functools.partial`和我们的`asyncio.get_running_loop`调用，减少了我们的总代码行数。

列表 7.7 使用 to_thread 协程

```
import requests
import asyncio
from util import async_timed

def get_status_code(url: str) -> int:
    response = requests.get(url)
    return response.status_code

@async_timed()
async def main():
    urls = ['https:// www .example .com' for _ in range(1000)]
    tasks = [asyncio.to_thread(get_status_code, url) for url in urls]
    results = await asyncio.gather(*tasks)
    print(results)

asyncio.run(main())
```

到目前为止，我们只看到了如何在线程中运行阻塞代码。结合线程与 asyncio 的力量在于，我们可以在等待线程完成时运行其他代码。为了了解如何在线程运行时运行其他代码，我们将回顾第六章中的示例，该示例定期输出长时间运行任务的状态。

## 7.3 锁、共享数据和死锁

与多进程代码类似，多线程代码在存在共享数据时也容易受到竞态条件的影响，因为我们无法控制执行顺序。任何时候，如果你有两个或多个线程或进程可能修改同一非线程安全数据的共享部分，你都需要利用锁来正确同步访问。从概念上讲，这与我们在多进程中采取的方法没有不同；然而，线程的内存模型略微改变了这种方法。

回想一下，在使用多进程时，我们创建的进程默认不共享内存。这意味着我们需要创建特殊的共享内存对象并正确初始化它们，以便每个进程都可以从这个对象中读取和写入。由于线程*确实*可以访问其父进程的相同内存，我们不再需要这样做，线程可以直接访问共享变量。

这简化了事情，但由于我们不会使用内置锁的共享 `Value` 对象，我们需要自己创建它们。为此，我们需要使用线程模块的 `Lock` 实现，这与我们在多进程中使用的不一样。这就像从线程模块导入 `Lock` 并在代码的关键部分调用其 `acquire` 和 `release` 方法，或者在使用上下文管理器时使用它一样简单。

要了解如何使用锁进行线程操作，让我们回顾一下第六章中的任务，即跟踪和显示长时间任务的进度。我们将使用我们之前的例子，即发出数千个网络请求，并使用一个共享计数器来跟踪到目前为止我们已经完成了多少请求。

列表 7.8 打印请求状态

```
import functools
import requests
import asyncio
from concurrent.futures import ThreadPoolExecutor
from threading import Lock
from util import async_timed

counter_lock = Lock()
counter: int = 0

def get_status_code(url: str) -> int:
    global counter
    response = requests.get(url)
    with counter_lock:
        counter = counter + 1
    return response.status_code

async def reporter(request_count: int):
    while counter < request_count:
        print(f'Finished {counter}/{request_count} requests')
        await asyncio.sleep(.5)

@async_timed()
async def main():
    loop = asyncio.get_running_loop()
    with ThreadPoolExecutor() as pool:
        request_count = 200
        urls = ['https:// www .example .com' for _ in range(request_count)]
        reporter_task = asyncio.create_task(reporter(request_count))
        tasks = [loop.run_in_executor(pool, functools.partial(get_status_code, url)) for url in urls]
        results = await asyncio.gather(*tasks)
        await reporter_task
        print(results)

asyncio.run(main())
```

这应该看起来很熟悉，因为它就像我们在第六章中编写以输出 `map` 操作进度的代码一样。我们创建了一个全局 `counter` 变量以及一个 `counter_lock`，以在关键部分同步对其的访问。在我们的 `get_status_code` 函数中，我们在增加计数器时获取锁。然后，在我们的主协程中，我们启动一个后台任务报告器，每 500 毫秒输出我们已经完成的请求数量。运行此代码，你应该会看到类似以下内容的输出：

```
Finished 0/200 requests
Finished 48/200 requests
Finished 97/200 requests
Finished 163/200 requests
```

我们现在已经了解了多线程和多进程中使用锁的基本知识，但关于锁还有很多东西要学习。接下来，我们将探讨 *可重入性* 的概念。

### 7.3.1 可重入锁

简单的锁对于协调多个线程对共享变量的访问很有效，但当线程尝试获取它已经获取的锁时会发生什么？这是否甚至安全？由于是同一线程获取锁，根据定义这是单线程的，因此应该是线程安全的。

虽然这种访问应该是没有问题的，但它确实会与迄今为止我们使用的锁产生问题。为了说明这一点，让我们想象我们有一个递归求和函数，它接受一个整数列表并产生该列表的总和。我们想要求和的列表可以从多个线程中修改，因此我们需要使用锁来确保我们在求和操作期间所求和的列表不会被修改。让我们尝试使用一个普通的锁来实现这一点，看看会发生什么。我们还会添加一些控制台输出，以查看我们的函数是如何执行的。

列表 7.9 使用锁的递归

```
from threading import Lock, Thread
from typing import List

list_lock = Lock()

def sum_list(int_list: List[int]) -> int:
    print('Waiting to acquire lock...')
    with list_lock:
        print('Acquired lock.')
        if len(int_list) == 0:
            print('Finished summing.')
            return 0
        else:
            head, *tail = int_list
            print('Summing rest of list.')
            return head + sum_list(tail)

thread = Thread(target=sum_list, args=([1, 2, 3, 4],))
thread.start()
thread.join()
```

如果你运行此代码，你会看到以下几条消息，然后应用程序将永远挂起：

```
Waiting to acquire lock...
Acquired lock.
Summing rest of list.
Waiting to acquire lock...
```

为什么会出现这种情况？如果我们逐步分析，第一次获取`list_lock`是完全没有问题的。然后我们解包列表，并递归地调用`sum_list`方法处理列表的剩余部分。这导致我们尝试第二次获取`list_lock`。这就是我们的代码挂起的地方，因为我们已经获取了锁，所以我们永远阻塞在尝试第二次获取锁。这也意味着我们永远不会退出第一个`with`块，无法释放锁；我们正在等待一个永远不会释放的锁！

由于这个递归是从发起它的同一个线程中来的，因此获取锁多次不应该有问题，因为这不会导致竞态条件。为了支持这些用例，线程库提供了可重入锁。可重入锁是一种特殊的锁，可以被同一个线程多次获取，允许该线程“重新进入”关键部分。线程模块在`RLock`类中提供了可重入锁。我们可以通过修改上述代码的两行来修复问题——导入语句和`list_lock`的创建：

```
from threading import Rlock

list_lock = RLock()
```

如果我们修改这些行，我们的代码将正常工作，并且单个线程将能够多次获取锁。内部，可重入锁通过保持递归计数来工作。每次我们从第一次获取锁的线程获取锁时，计数增加，每次我们释放锁时，计数减少。当计数为 0 时，锁最终被释放，以便其他线程获取它。

让我们考察一个更贴近现实世界的应用，以真正理解使用锁的递归概念。想象一下，我们正在尝试构建一个线程安全的整数列表类，该类包含一个方法，用于查找并替换列表中所有特定值的元素。这个类将包含一个普通的 Python 列表和一个我们用来防止竞态条件的锁。我们将假装现有的类已经有一个名为`indices_of(to_find: int)`的方法，该方法接受一个整数并返回列表中所有匹配`to_find`的索引。由于我们想要遵循 DRY（不要重复自己）原则，我们将在定义我们的查找和替换方法时重用这个方法（注意这实际上并不是最有效的方法，但我们这样做是为了说明概念）。这意味着我们的类和方法将类似于以下列表。

列表 7.10 线程安全的列表类

```
from threading import Lock
from typing import List

class IntListThreadsafe:

    def __init__(self, wrapped_list: List[int]):
        self._lock = Lock()
        self._inner_list = wrapped_list

    def indices_of(self, to_find: int) -> List[int]:
        with self._lock:
            enumerator = enumerate(self._inner_list)
            return [index for index, value in enumerator if value == to_find]

    def find_and_replace(self,
                         to_replace: int,
                         replace_with: int) -> None:
        with self._lock:
            indices = self.indices_of(to_replace)
            for index in indices:
                self._inner_list[index] = replace_with

threadsafe_list = IntListThreadsafe([1, 2, 1, 2, 1])
threadsafe_list.find_and_replace(1, 2)
```

如果在调用`indices_of`方法期间，来自另一个线程的人修改了列表，我们可能会得到一个错误的返回值，因此在我们搜索匹配索引之前，我们需要获取锁。我们的`find_and_replace`方法也必须出于相同的原因获取锁。然而，使用正常的锁，当我们调用`find_and_replace`时，我们最终会永远挂起。查找和替换方法首先获取锁，然后调用另一个方法，该方法尝试获取相同的锁。在这种情况下，切换到`RLock`将解决这个问题，因为`find_and_replace`的任何调用都将始终从同一线程获取任何锁。这说明了何时需要使用可重入锁的通用公式。如果你正在开发一个具有方法 A 的线程安全类，该方法获取锁，并且还有一个方法 B 也需要获取锁*并且*调用方法 A，你很可能需要使用可重入锁。

### 7.3.2 死锁

你可能从新闻中关于政治谈判的概念中熟悉了*死锁*，其中一方对另一方提出要求，而另一方则提出反要求。双方对下一步行动意见不一，谈判陷入僵局。在计算机科学中，这个概念类似，我们达到一个状态，其中对共享资源存在竞争但没有解决方案，我们的应用程序将永远挂起。

在上一节中我们看到的问题，即非可重入锁可能导致我们的程序永远挂起，是死锁的一个例子。在这种情况下，我们陷入了一种与自己陷入僵局的谈判状态，要求获取永远不会释放的锁。这种情况也可能发生在我们有两个线程使用多个锁时。图 7.1 阐述了这种情况：如果线程`A`请求线程`B`已获取的锁，而线程`B`正在请求线程`A`已获取的锁，我们将陷入僵局并发生死锁。在这种情况下，使用可重入锁不会有所帮助，因为我们有多个线程卡在等待其他线程持有的资源上。

![07-01](img/07-01.png)

图 7.1 线程 1 和 2 大约同时获取锁 A 和 B。然后，线程 1 等待获取锁 B，而该锁被线程 2 持有；同时，线程 2 正在等待获取 A，而该锁被线程 1 持有。这种循环依赖导致死锁，并将使应用程序挂起。

让我们看看如何在代码中创建这种类型的死锁。我们将创建两个锁，锁`A`和`B`，以及两个需要获取这两个锁的方法。一个方法将首先获取`A`然后获取`B`，另一个方法将首先获取`B`然后获取`A`。

列表 7.11 代码中的死锁

```
from threading import Lock, Thread
import time

lock_a = Lock()
lock_b = Lock()

def a():
    with lock_a:                                         ❶
        print('Acquired lock a from method a!')
        time.sleep(1)                                    ❷
        with lock_b:                                     ❸
            print('Acquired both locks from method a!')

def b():
    with lock_b:                                         ❸
        print('Acquired lock b from method b!')
        with lock_a:                                     ❶
            print('Acquired both locks from method b!')
thread_1 = Thread(target=a)
thread_2 = Thread(target=b)
thread_1.start()
thread_2.start()
thread_1.join()
thread_2.join()
```

❶ 获取锁 A。

❷ 睡眠 1 秒；这确保我们创建了产生死锁的正确条件。

❸ 获取锁 B。

当我们运行此代码时，我们将看到以下输出，并且我们的应用程序将永远挂起：

```
Acquired lock a from method a!
Acquired lock b from method b!
```

我们首先调用方法 `A` 并获取锁 `A`，然后引入一个人工延迟，给方法 `B` 获取锁 `B` 的机会。这使得我们处于一个状态，其中方法 `A` 持有锁 `A`，方法 `B` 持有锁 `B`。接下来，方法 `A` 尝试获取锁 `B`，但方法 `B` 正在持有那个锁。同时，方法 `B` 尝试获取锁 `A`，但方法 `A` 正在持有它，陷入等待 `B` 释放锁的状态。两种方法都陷入等待对方释放资源的状态，我们达到了僵局。

我们如何处理这种情况？一个解决方案是所谓的“鸵鸟算法”，这个名字来源于这种情况（尽管鸵鸟实际上并不这样行为）。在这种策略中，我们忽略问题，并制定一个策略，在遇到问题时重新启动我们的应用程序。这种方法的驱动思想是，如果问题发生的频率足够低，投资于修复是不值得的。如果你从上面的代码中移除 `sleep`，你很少会看到死锁发生，因为它依赖于一个非常特定的操作序列。这并不是真正的修复，也不是理想的解决方案，但是一种用于很少发生的死锁的策略。

然而，在我们的情况下有一个简单的解决方案，即我们改变两种方法中的锁，使其总是以相同的顺序获取。例如，方法 `A` 和 `B` 都可以先获取锁 `A`，然后获取锁 `B`。这样就能解决问题，因为我们永远不会以可能导致死锁的顺序获取锁。另一种选择是将锁重构，以便我们只使用一个而不是两个。只有一个锁的情况下不可能发生死锁（不包括我们之前看到的可重入死锁）。总的来说，当处理需要获取的多个锁时，问问自己，“我是不是以一致的顺序获取这些锁？有没有一种方法可以重构它以只使用一个锁？”

我们现在已经看到了如何有效地使用线程与 asyncio 结合，并研究了更复杂的锁定场景。接下来，让我们看看如何使用线程将 asyncio 集成到可能无法与 asyncio 畅通合作的现有同步应用程序中。

## 7.4 在单独的线程中事件循环

我们主要关注构建完全从底层使用协程和 asyncio 实现的应用程序。当我们有任何不适合单线程并发模型的工作时，我们就在线程或进程中运行它。并非所有应用程序都适合这种范式。如果我们正在一个现有的同步应用程序中工作，并希望集成 asyncio 呢？

我们可能遇到这种情况的一种情况是构建桌面用户界面。构建 GUI 的框架通常运行它们自己的事件循环，并且事件循环会阻塞主线程。这意味着任何长时间运行的操作都可能使用户界面冻结。此外，这个 UI 事件循环会阻止我们创建 asyncio 事件循环。在本节中，我们将学习如何通过在 Tkinter 中构建一个响应式的 HTTP 压力测试用户界面来使用多线程同时运行多个事件循环。

### 7.4.1 Tkinter 简介

Tkinter 是默认 Python 安装中提供的一个平台无关的桌面图形用户界面（GUI）工具包。简称为“Tk 接口”，它是 tcl 语言编写的低级 Tk GUI 工具包的接口。随着 Tkinter Python 库的创建，Tk 已经成为 Python 开发者构建桌面用户界面的流行方式。

Tkinter 有一些“小部件”，例如标签、文本框和按钮，我们可以将它们放置在桌面窗口中。当我们与一个小部件交互，比如输入文本或按按钮时，我们可以触发一个函数来执行代码。响应用户操作运行的代码可能非常简单，比如更新另一个小部件或触发另一个操作。

Tkinter 以及许多其他 GUI 库，通过它们自己的事件循环绘制小部件和处理小部件交互。事件循环不断重绘应用程序，处理事件，并检查是否有代码应该在小部件事件响应时运行。为了熟悉 Tkinter 和其事件循环，让我们创建一个基本的 `hello` `world` 应用程序。我们将创建一个带有“说你好”按钮的应用程序，当我们点击它时，它将在控制台输出“Hello there！”

列表 7.12 使用 Tkinter 的“Hello world”

```
import tkinter
from tkinter import ttk

window = tkinter.Tk()
window.title('Hello world app')
window.geometry('200x100')

def say_hello():
    print('Hello there!')

hello_button = ttk.Button(window, text='Say hello', command=say_hello)
hello_button.pack()

window.mainloop()
```

此代码首先创建一个 Tkinter 窗口（见图 7.2），并设置应用程序标题和窗口大小。然后我们在窗口上放置一个按钮，并将其命令设置为 `say_hello` 函数。当用户按下此按钮时，`say_hello` 函数执行，打印出我们的消息。然后我们调用 `window.mainloop()`，这启动了 Tk 事件循环，运行我们的应用程序。

![07-02](img/07-02.png)

图 7.2 列表 7.12 的“Hello world”应用程序

在这里需要注意的是，我们的应用程序将在 `window.mainloop()` 上阻塞。内部，这个方法运行 Tk 事件循环。这是一个无限循环，它会检查窗口事件并不断重绘窗口，直到我们关闭它。Tk 事件循环与 asyncio 事件循环有有趣的相似之处。例如，如果我们尝试在我们的按钮的命令中运行阻塞工作会怎样？如果我们使用 `time.sleep(10)` 给 `say_hello` 函数添加 10 秒的延迟，我们就会开始看到问题：我们的应用程序将冻结 10 秒！

与 asyncio 类似，Tkinter 在其事件循环中运行 *所有* 内容。这意味着如果我们有一个长时间运行的操作，比如发送网络请求或加载大文件，我们将阻塞 tk 事件循环，直到该操作完成。对用户的影响是 UI 挂起并且变得无响应。用户无法点击任何按钮，我们无法更新任何带有状态或进度的控件，操作系统可能会显示一个旋转器（如图 7.3 中的示例）来指示应用程序挂起。这显然是一个不希望看到的、无响应的用户界面。

![07-03](img/07-03.png)

图 7.3 当我们在 Mac 上阻塞事件循环时，会出现令人恐惧的“厄运沙滩球”。

这是一个异步编程理论上可以帮助我们的例子。如果我们可以发出不会阻塞 tk 事件循环的异步请求，我们可以避免这个问题。这比看起来要复杂，因为 Tkinter 并不了解 asyncio，你不能传递一个协程在按钮点击时运行。我们可以尝试在同一个线程中同时运行两个事件循环，但这不会起作用。Tkinter 和 asyncio 都是单线程的——这个想法与尝试在同一个线程中同时运行两个无限循环是一样的，这是不可能的。如果我们先启动 asyncio 事件循环，那么 asyncio 事件循环将阻止 Tkinter 循环运行，反之亦然。我们有没有办法在单线程应用程序旁边运行 asyncio 应用程序？

实际上，我们可以通过在一个单独的线程中运行 asyncio 事件循环来组合这两个事件循环，创建一个功能性的应用程序。让我们看看如何通过一个应用程序来实现这一点，该应用程序将使用进度条响应用户关于长时间运行任务状态的更新。

### 7.4.2 使用 asyncio 和线程构建响应式 UI

首先，让我们介绍我们的应用程序并绘制一个基本的用户界面。我们将构建一个 URL 压力测试应用程序。该应用程序将接受一个 URL 和许多要发送的请求作为输入。当我们按下提交按钮时，我们将使用 aiohttp 尽快发送网络请求，向所选的 web 服务器提供预定义的负载。由于这可能需要很长时间，我们将添加一个进度条来可视化测试的进度。我们将在完成总请求的每 1% 后更新进度条以显示进度。此外，如果用户想要的话，我们可以让他们取消请求。我们的用户界面将包含一些小部件，包括用于测试 URL 的文本输入框、用于输入我们希望发出的请求数量的文本输入框、一个开始按钮和一个进度条。我们将设计一个类似于图 7.4 中插图的用户界面。

![07-04](img/07-04.png)

图 7.4 URL 请求器 GUI

现在我们已经绘制了我们的 UI 草图，我们需要思考如何让两个事件循环并行运行。基本想法是，Tkinter 事件循环将在主线程中运行，而我们将异步事件循环在单独的线程中运行。然后，当用户点击“提交”时，我们将协程提交给异步事件循环以运行压力测试。当压力测试运行时，我们将从异步事件循环向 Tkinter 事件循环发出命令以更新我们的进度。这给我们提供了一个类似于图 7.5 所示的架构。

![07-05](img/07-05.png)

图 7.5 tk 事件循环将任务提交给异步事件循环，该循环在单独的线程中运行。

这种新的架构包括线程间的通信。在这种情况下，我们需要小心处理竞态条件，尤其是由于异步事件循环**不是**线程安全的！Tkinter 的设计考虑了线程安全，因此从单独的线程中调用它（至少在 Python 3+中）时，我们较少担心。

我们可能会倾向于使用`asyncio.run`从 Tkinter 提交协程，但这个函数会阻塞，直到我们传递的协程完成，这将导致 Tkinter 应用程序挂起。我们需要一个函数，可以将协程提交给事件循环而不产生任何阻塞。有几个新的异步函数需要学习，这些函数既是非阻塞的，又内置了线程安全性，以便正确地提交此类工作。第一个是在异步事件循环上的一个名为`call_soon_threadsafe`的方法。这个函数接受一个 Python 函数（不是一个协程），并安排它在异步事件循环的下一个迭代中以线程安全的方式执行。第二个函数是`asyncio.run_coroutine_threadsafe`。这个函数接受一个协程，并以线程安全的方式提交它，立即返回一个我们可以用来访问协程结果的 future。重要的是，并且令人困惑的是，这个 future**不是**异步 future，而是来自`concurrent.futures`模块。背后的逻辑是，异步 future 不是线程安全的，但`concurrent.futures` future 是。然而，这个`future`类具有与异步模块中的 future 相同的功能。

让我们开始定义和实现一些类，以构建基于上述描述的压力测试应用程序。我们将首先构建一个压力测试类。这个类将负责启动和停止一个压力测试，并跟踪完成请求的数量。它的构造函数将接受一个 URL、一个 asyncio 事件循环、要发起的请求数量以及一个进度更新回调函数。当我们想要触发进度条更新时，我们将调用这个回调函数。当我们实现 UI 时，这个回调函数将触发进度条的更新。内部，我们将计算一个刷新率，这是我们执行回调的速率。我们将默认这个速率为计划发送的总请求的 1%。

列表 7.13 压力测试类

```
import asyncio
from concurrent.futures import Future
from asyncio import AbstractEventLoop
from typing import Callable, Optional
from aiohttp import ClientSession

class StressTest:

    def __init__(self,
                 loop: AbstractEventLoop,
                 url: str,
                 total_requests: int,
                 callback: Callable[[int, int], None]):
        self._completed_requests: int = 0
        self._load_test_future: Optional[Future] = None
        self._loop = loop
        self._url = url
        self._total_requests = total_requests
        self._callback = callback
        self._refresh_rate = total_requests // 100

    def start(self):                                                       ❶
        future = asyncio.run_coroutine_threadsafe(self._make_requests(), self._loop)
        self._load_test_future = future

    def cancel(self):
        if self._load_test_future:
            self._loop.call_soon_threadsafe(self._load_test_future.cancel) ❷

    async def _get_url(self, session: ClientSession, url: str):
        try:
            await session.get(url)
        except Exception as e:
            print(e)
        self._completed_requests = self._completed_requests + 1 
        if self._completed_requests % self._refresh_rate == 0 \            ❸
                or self._completed_requests == self._total_requests:
            self._callback(self._completed_requests, self._total_requests)

    async def _make_requests(self):
        async with ClientSession() as session:
            reqs = [self._get_url(session, self._url) for _ in range(self._total_requests)]
            await asyncio.gather(*reqs)
```

❶ 开始发起请求，并存储未来，以便在需要时可以稍后取消。

❷ 如果我们要取消，请在负载测试未来上调用取消函数。

❸ 一旦完成 1% 的请求，就使用完成请求的数量和总请求数量调用回调函数。

在我们的 `start` 方法中，我们使用 `_make_requests` 调用 `run_coroutine_threadsafe`，这将开始在 asyncio 事件循环上发起请求。我们还在 `_load_test_future` 中跟踪这个返回的未来。跟踪这个未来让我们可以在 `cancel` 方法中取消负载测试。在我们的 `_make_requests` 方法中，我们创建一个协程列表来发起所有的网络请求，并将它们传递给 `asyncio.gather` 来运行。我们的 `_get_url` 协程发起请求，增加 `_completed_requests` 计数器，并在必要时调用回调函数以提供完成请求的总数。我们可以通过简单地实例化这个类并调用 `start` 方法来使用这个类，也可以通过调用 `cancel` 方法来取消。

值得注意的是，尽管多个协程会更新 `_completed_requests` 计数器，但我们没有在它周围使用任何锁定。记住，asyncio 是单线程的，并且 asyncio 事件循环在任何给定时间只运行一段 Python 代码。这导致在使用 asyncio 时，即使它在多个线程之间发生时是非原子的，增加计数器也是原子的。asyncio 保存我们免受许多在多线程中看到的竞争条件，但并非所有。我们将在后面的章节中进一步探讨这一点。

接下来，让我们实现我们的 Tkinter GUI 以使用这个负载测试类。为了代码的整洁性，我们将直接从`TK`类派生并初始化我们的小部件在构造函数中。当用户点击开始按钮时，我们将创建一个新的`StressTest`实例并启动它。现在的问题是我们将什么传递给`StressTest`实例作为回调？由于我们的回调将在工作线程中被调用，因此线程安全性成为一个问题。如果我们从工作线程修改共享数据，而主线程也可以修改这些数据，这可能会导致竞态条件。在我们的情况下，由于 Tkinter 内置了线程安全性，并且我们只是更新进度条，我们应该没问题。但如果我们需要处理共享数据呢？锁定是一种方法，但如果我们能在主线程中运行回调，我们将避免任何竞态条件。我们将使用一个通用模式来演示如何做到这一点，尽管直接更新进度条应该是安全的。

实现这一点的常见模式是使用`queue`模块中的共享线程安全队列。我们的 asyncio 线程可以将进度更新放入这个队列。然后，我们的 Tkinter 线程可以在其线程中检查这个队列以获取更新，并在正确的线程中更新进度条。我们需要告诉 Tkinter 在主线程中轮询队列以做到这一点。

Tkinter 有一个方法允许我们在主线程中按指定的时间增量排队运行一个函数，这个方法叫做`after`。我们将使用这个方法来运行一个询问队列是否有新的进度更新的方法（列表 7.14）。如果有，我们可以从主线程安全地更新进度条。我们将每 25 毫秒轮询队列一次，以确保我们以合理的延迟获得更新。

Tkinter 真的线程安全吗？

如果你搜索 Tkinter 和线程安全性，你会找到很多相互矛盾的信息。Tkinter 的线程情况相当复杂。这在一定程度上是因为，在过去的几年里，Tk 和 Tkinter 缺乏适当的线程支持。即使在添加了线程模式之后，它也有几个后来被修复的 bug。Tk 支持非线程模式和线程模式。在非线程模式下，没有线程安全性；并且从除了主线程之外的其他线程中使用 Tkinter 可能会导致崩溃。在 Python 的旧版本中，Tk 线程安全性没有被打开；然而，在 Python 3 及以后的版本中，线程安全性默认开启，我们有线程安全的保证。在线程模式下，如果从工作线程发出更新，Tkinter 会获取互斥锁并将更新事件写入主线程的队列以供稍后处理。发生这种情况的相关代码在 CPython 的`Modules/_tkinter.c`中的`Tkapp_Call`函数中。

列表 7.14 Tkinter GUI

```
from queue import Queue
from tkinter import Tk
from tkinter import Label
from tkinter import Entry
from tkinter import ttk
from typing import Optional
from chapter_07.listing_7_13 import StressTest

class LoadTester(Tk):

    def __init__(self, loop, *args, **kwargs):                             ❶
        Tk.__init__(self, *args, **kwargs)
        self._queue = Queue()
        self._refresh_ms = 25

        self._loop = loop
        self._load_test: Optional[StressTest] = None
        self.title('URL Requester')

        self._url_label = Label(self, text="URL:")
        self._url_label.grid(column=0, row=0)

        self._url_field = Entry(self, width=10)
        self._url_field.grid(column=1, row=0)

        self._request_label = Label(self, text="Number of requests:")
        self._request_label.grid(column=0, row=1)

        self._request_field = Entry(self, width=10)
        self._request_field.grid(column=1, row=1)

        self._submit = ttk.Button(self, text="Submit", command=self._start)❷
        self._submit.grid(column=2, row=1)

        self._pb_label = Label(self, text="Progress:")
        self._pb_label.grid(column=0, row=3)

        self._pb = ttk.Progressbar(self, orient="horizontal", length=200, mode="determinate")
        self._pb.grid(column=1, row=3, columnspan=2)
    def _update_bar(self, pct: int):                                       ❸
        if pct == 100:
            self._load_test = None
            self._submit['text'] = 'Submit'
        else:
            self._pb['value'] = pct
            self.after(self._refresh_ms, self._poll_queue)

    def _queue_update(self, completed_requests: int, total_requests: int): ❹
        self._queue.put(int(completed_requests / total_requests * 100))

    def _poll_queue(self):                                                 ❺
        if not self._queue.empty():
            percent_complete = self._queue.get()
            self._update_bar(percent_complete)
        else:
            if self._load_test:
                self.after(self._refresh_ms, self._poll_queue)

    def _start(self):                                                      ❻
        if self._load_test is None:
            self._submit['text'] = 'Cancel'
            test = StressTest(self._loop,
                              self._url_field.get(),
                              int(self._request_field.get()),
                              self._queue_update)
            self.after(self._refresh_ms, self._poll_queue)
            test.start()
            self._load_test = test
        else:
            self._load_test.cancel()
            self._load_test = None
            self._submit['text'] = 'Submit'
```

❶ 在我们的构造函数中，我们设置了文本输入、标签、提交按钮和进度条。

❷ 当点击时，我们的提交按钮将调用 _start 方法。

❸ 更新条方法将进度条设置为从 0 到 100 的完成百分比。此方法应仅在主线程中调用。

❹ 此方法是我们传递给压力测试的回调；它将进度更新添加到队列中。

❺ 尝试从队列中获取进度更新；如果我们有更新，则更新进度条。

❻ 启动负载测试，并开始每 25 毫秒轮询队列更新。

在我们应用程序的构造函数中，我们创建了用户界面所需的所有小部件。最值得注意的是，我们创建了用于测试 URL 和要运行的请求数的`Entry`小部件，一个提交按钮和一个水平进度条。我们还使用`grid`方法适当地排列这些小部件在窗口中。

当我们创建提交按钮小部件时，我们将命令指定为`_start`方法。此方法将创建一个`StressTest`对象并开始运行它，除非我们已经在运行负载测试，在这种情况下我们将取消它。当我们创建一个`StressTest`对象时，我们将`_queue_update`方法作为回调传递。`StressTest`对象将在有进度更新要发布时调用此方法。当此方法运行时，我们计算适当的百分比并将其放入队列。然后我们使用 Tkinter 的`after`方法安排每 25 毫秒运行一次`_poll_queue`方法。

使用队列作为共享通信机制而不是直接调用`_update_bar`将确保我们的`_update_bar`方法在 Tkinter 事件循环线程中运行。如果我们不这样做，进度条更新将在 asyncio 事件循环中发生，因为回调是在该线程中运行的。

现在我们已经实现了 UI 应用程序，我们可以将这些组件全部粘合在一起以创建一个完整工作的应用程序。我们将创建一个新的线程在后台运行事件循环，然后启动我们新创建的`LoadTester`应用程序。

列表 7.15 负载测试器应用程序

```
import asyncio
from asyncio import AbstractEventLoop
from threading import Thread
from chapter_07.listing_7_14 import LoadTester

class ThreadedEventLoop(Thread):                  ❶
    def __init__(self, loop: AbstractEventLoop):
        super().__init__()
        self._loop = loop
        self.daemon = True

    def run(self):
        self._loop.run_forever()

loop = asyncio.new_event_loop()

asyncio_thread = ThreadedEventLoop(loop)
asyncio_thread.start()                            ❷

app = LoadTester(loop)                            ❸
app.mainloop()
```

❶ 我们创建一个新的线程类来永久运行 asyncio 事件循环。

❷ 启动新的线程在后台运行 asyncio 事件循环。

❸ 创建负载测试器 Tkinter 应用程序，并启动其主事件循环。

我们首先定义一个继承自`Thread`的`ThreadedEventLoopClass`来运行我们的事件循环。在这个类的构造函数中，我们接受一个事件循环并将线程设置为守护线程。我们将线程设置为守护线程，因为 asyncio 事件循环将在这个线程中阻塞并永久运行。这种无限循环将防止我们的 GUI 应用程序在非守护模式下运行时关闭。在线程的`run`方法中，我们调用事件循环的`run_forever`方法。这个方法的名字起得很好，因为它确实只是开始无限运行事件循环，直到我们停止事件循环。

一旦我们创建了这个类，我们就使用`new_event_loop`方法创建一个新的 asyncio 事件循环。然后我们创建一个`ThreadedEventLoop`实例，传入我们刚刚创建的循环并启动它。这创建了一个新的线程，我们的事件循环在其中运行。最后，我们创建`LoadTester`应用的实例并调用`mainloop`方法，启动 Tkinter 事件循环。

当我们运行这个应用的压力测试时，我们应该看到进度条平滑更新而不会冻结用户界面。我们的应用保持响应，并且我们可以随时点击取消来停止负载测试。在单独的线程中运行 asyncio 事件循环的技术对于构建响应式 GUI 非常有用，同时也适用于任何同步的遗留应用程序，在这些应用程序中协程和 asyncio 无法顺利运行。

我们已经看到了如何利用线程处理各种 I/O 密集型工作负载，但对于 CPU 密集型工作负载又该如何呢？回想一下，GIL 阻止我们在线程中并发运行 Python 字节码，但有一些值得注意的例外，这让我们可以在线程中执行一些 CPU 密集型工作。

## 7.5 使用线程处理 CPU 密集型工作

在 Python 中，全局解释器锁是一个复杂的话题。一般来说，多线程只适用于阻塞 I/O 工作，因为 I/O 操作会释放 GIL。这在大多数情况下是正确的，但并非所有情况。为了正确释放 GIL 并避免任何并发错误，正在运行的代码需要避免与 Python 对象（字典、列表、Python 整数等）交互。这可能会发生在我们库的大部分工作都在低级别的 C 代码中完成时。有一些值得注意的库，如 hashlib 和 NumPy，它们在纯 C 中执行 CPU 密集型工作并释放 GIL。这使得我们可以使用多线程来提高某些 CPU 密集型工作负载的性能。我们将检查两个这样的实例：为安全目的对敏感文本进行散列和用 NumPy 解决数据分析问题。

### 7.5.1 使用 hashlib 进行多线程

在当今世界，安全性从未如此重要。确保数据不被黑客读取是避免泄露敏感客户数据（如密码或其他可用于识别或伤害他们的信息）的关键。

散列算法通过取一段输入数据并创建一个新的数据块来解决此问题，该数据块对人类来说是不可读和不可恢复的（如果算法是安全的）。例如，密码“password”可能被散列成一个看起来更像是 `'a12bc21df'` 的字符串。虽然没有人可以读取或恢复输入数据，但我们仍然能够检查数据是否与散列匹配。这在验证用户登录时的密码或检查数据是否被篡改的场景中非常有用。

今天有许多不同的散列算法，例如 SHA512、BLAKE2 和 scrypt，尽管 SHA 不是存储密码的最佳选择，因为它容易受到暴力攻击。这些算法中的几个在 Python 的`hashlib`库中得到了实现。这个库中的许多函数在散列大于 2048 字节的 数据时会释放 GIL，因此多线程是一个提高此库性能的选项。此外，用于散列密码的`scrypt`函数始终释放 GIL。

让我们引入一个（希望是）假设的场景，看看在什么情况下多线程可能对`hashlib`有用。想象一下，你刚刚开始在一家成功组织担任首席软件架构师的新工作。你的经理分配给你第一个错误，让你开始学习公司的开发流程——登录系统的一个小问题。为了调试这个问题，你开始查看几个数据库表，令你惊讶的是，你注意到所有客户的密码都是以明文存储的！这意味着如果您的数据库被入侵，攻击者可以获取所有客户的密码并以他们的身份登录，可能暴露敏感数据，如保存的信用卡号码。你将这个问题带到经理的注意，他们要求你尽快找到解决问题的方案。

使用`scrypt`算法散列明文密码是解决这类问题的良好解决方案。它是安全的，原始密码无法恢复，因为它引入了*盐*。盐是一个随机数，确保我们得到的密码散列是唯一的。为了测试使用 scrypt，我们可以快速编写一个同步脚本来创建随机密码并散列它们，以了解事情将花费多长时间。在这个例子中，我们将测试 10,000 个随机密码。

列表 7.16 使用 scrypt 散列密码

```
import hashlib
import os
import string
import time
import random

def random_password(length: int) -> bytes:
    ascii_lowercase = string.ascii_lowercase.encode()
    return b''.join(bytes(random.choice(ascii_lowercase)) for _ in range(length))

passwords = [random_password(10) for _ in range(10000)]

def hash(password: bytes) -> str:
    salt = os.urandom(16)
    return str(hashlib.scrypt(password, salt=salt, n=2048, p=1, r=8))

start = time.time()

for password in passwords:
    hash(password)

end = time.time()
print(end - start)
```

我们首先编写一个函数来创建随机的小写密码，然后使用该函数创建 10,000 个 10 个字符的随机密码。然后我们使用`scrypt`函数散列每个密码。我们将省略细节（`scrypt`函数的 n、p 和 r 参数），但它们用于调整我们希望我们的散列有多安全以及内存/CPU 的使用情况。

在您拥有的服务器上运行此代码，这些服务器是 2.4 GHz 8 核心的机器，此代码只需超过 40 秒即可完成，这并不算太糟糕。问题是您拥有庞大的用户群，您需要散列 1,000,000,000 个密码。根据这个测试计算，散列整个数据库将需要超过 40 天！我们可以将数据集拆分并在多台机器上运行此程序，但考虑到速度如此之慢，我们需要很多机器来做这件事。我们能使用多线程来提高速度，从而减少所需的时间和机器吗？让我们应用我们关于多线程的知识来尝试一下。我们将创建一个线程池，并在多个线程中散列密码。

列表 7.17 使用多线程和 asyncio 进行散列

```
import asyncio
import functools
import hashlib
import os
from concurrent.futures.thread import ThreadPoolExecutor
import random
import string

from util import async_timed

def random_password(length: int) -> bytes:
    ascii_lowercase = string.ascii_lowercase.encode()
    return b''.join(bytes(random.choice(ascii_lowercase)) for _ in range(length))

passwords = [random_password(10) for _ in range(10000)]

def hash(password: bytes) -> str:
    salt = os.urandom(16)
    return str(hashlib.scrypt(password, salt=salt, n=2048, p=1, r=8))

@async_timed()
async def main():
    loop = asyncio.get_running_loop()
    tasks = []

    with ThreadPoolExecutor() as pool:
        for password in passwords:
            tasks.append(loop.run_in_executor(pool, functools.partial(hash, password)))

    await asyncio.gather(*tasks)

asyncio.run(main())
```

这种方法涉及我们创建一个线程池执行器，并为每个我们想要散列的密码创建一个任务。由于`hashlib`释放了 GIL，我们实现了相当不错的性能提升。这段代码大约运行了 5 秒，而之前我们得到了 40 秒。我们刚刚将运行时间从 47 天减少到略超过 5 天！作为下一步，我们可以将这个应用程序在不同的机器上并行运行，以进一步减少运行时间，或者我们可以获得一个具有更多 CPU 核心的机器。

### 7.5.2 使用 NumPy 进行多线程

NumPy 是一个非常流行的 Python 库，在数据科学和机器学习项目中广泛使用。它包含了许多常见的数学函数，这些函数适用于数组和矩阵，并且通常比纯 Python 数组表现更好。这种性能提升是因为底层库的大部分是用 C 和 Fortran 实现的，这两种语言都是底层语言，通常比 Python 更高效。

因为这个库的许多操作都在 Python 之外的底层代码中，这为 NumPy 释放 GIL 并允许我们多线程部分代码提供了机会。这里的限制是这种功能没有很好地记录，但通常可以假设矩阵操作可能被多线程以提高性能。话虽如此，根据`numpy`函数的实现方式，这种提升可能是大或小的。如果代码直接调用 C 函数并释放 GIL，那么可能获得更大的提升；如果围绕任何底层调用有很多支持 Python 代码，那么提升将较小。鉴于这一点没有很好地记录，你可能不得不尝试在你的应用程序中特定的瓶颈处添加多线程（你可以通过分析来确定瓶颈所在），并基准测试你获得的收益。然后你需要决定额外的复杂性是否值得你获得的任何潜在收益。

为了在实践中看到这一点，我们将创建一个包含 50 行、40 亿个数据点的大型矩阵。我们的任务将是获取每一行的平均值。NumPy 有一个高效的函数`mean`来计算这个值。这个函数有一个轴参数，它允许我们在一个轴上计算所有平均值，而无需编写循环。在我们的例子中，轴 1 将计算每一行的平均值。

列表 7.18 使用 NumPy 计算大型矩阵的平均值

```
import numpy as np
import time

data_points = 4000000000
rows = 50
columns = int(data_points / rows)

matrix = np.arange(data_points).reshape(rows, columns)

s = time.time()

res = np.mean(matrix, axis=1)

e = time.time()
print(e - s)
```

这个脚本首先创建一个包含 40 亿个整数数据点的数组，范围从 10 亿到 40 亿（请注意，这需要相当多的内存；如果你的应用程序因为内存不足而崩溃，请降低这个数字）。然后我们将数组“重塑”成一个有 50 行的矩阵。最后，我们调用 NumPy 的`mean`函数，轴为 1，计算每一行的平均值。总的来说，这个脚本在一个 8 核心 2.4 GHz CPU 上大约运行了 25-30 秒。让我们稍微修改一下这段代码，使其能够使用线程。我们将为每一行的中值运行一个单独的线程，并使用`asyncio.gather`等待所有行的中值。

列表 7.19 使用 NumPy 进行多线程

```
import functools
from concurrent.futures.thread import ThreadPoolExecutor
import numpy as np
import asyncio
from util import async_timed

def mean_for_row(arr, row):
    return np.mean(arr[row])

data_points = 4000000000
rows = 50
columns = int(data_points / rows)

matrix = np.arange(data_points).reshape(rows, columns)

@async_timed()
async def main():
    loop = asyncio.get_running_loop()
    with ThreadPoolExecutor() as pool:
        tasks = []
        for i in range(rows):
            mean = functools.partial(mean_for_row, matrix, i)
            tasks.append(loop.run_in_executor(pool, mean))

        results = asyncio.gather(*tasks)

asyncio.run(main())
```

首先，我们创建了一个 `mean_for_row` 函数，用于计算单行的平均值。由于我们的计划是在单独的线程中计算每一行的平均值，因此我们不能再像以前那样使用带有轴的 `mean` 函数。然后，我们使用线程池执行器创建一个主协程，并创建一个任务来计算每一行的平均值，使用 `gather` 等待所有计算完成。

在同一台机器上，此代码大约运行了 9-10 秒，性能提升了近 3 倍！在某些情况下，多线程可以帮助我们使用 NumPy，尽管在撰写本文时，关于哪些内容可以从线程中受益的文档是缺乏的。如果有疑问，如果线程可以帮助 CPU 密集型工作负载，最好的方法是测试它并对其进行基准测试。

此外，请注意，在尝试多线程或多进程以提升性能之前，你的 NumPy 代码应该尽可能地向量化。这意味着要避免像 Python 循环或 NumPy 的 `apply_along_axis` 函数这样的东西，因为它们只是隐藏了一个循环。使用 NumPy 时，你通常会看到通过尽可能地将计算推送到库的低级实现而获得更好的性能。

## 摘要

+   我们已经学会了如何使用 threading 模块来运行 I/O 密集型工作。

+   我们已经学会了如何在应用程序关闭时干净地终止线程。

+   我们已经学会了如何使用线程池执行器将工作分配给线程池。这允许我们使用 asyncio API 方法，如 `gather`，来等待线程的结果。

+   我们已经学会了如何使用线程池和 asyncio 来运行 I/O 密集型工作，从而提高性能。

+   我们已经学会了如何使用 threading 模块中的锁来避免竞争条件。我们还学会了如何使用可重入锁来避免死锁。

+   我们已经学会了如何在单独的线程中运行 asyncio 事件循环，并以线程安全的方式向其中发送协程。这使得我们可以使用 Tkinter 等框架构建响应式的用户界面。

+   我们已经学会了如何使用 `hashlib` 和 `numpy` 进行多线程。底层库有时会释放 GIL，这让我们可以使用线程来执行 CPU 密集型工作。
