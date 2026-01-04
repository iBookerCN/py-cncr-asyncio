# 4 并发网络请求

本章涵盖

+   异步上下文管理器

+   使用 aiohttp 进行异步网络请求

+   使用`gather`并发运行网络请求

+   使用`as` `completed`处理结果

+   使用`wait`跟踪进行中的请求

+   为请求组设置和处理超时以及取消请求

在第三章，我们学习了套接字的内部工作原理，并构建了一个基本的回声服务器。现在我们已经看到了如何设计一个基本的应用程序，我们将运用这些知识来制作并发、非阻塞的网络请求。利用 asyncio 进行网络请求允许我们同时进行数百次请求，与同步方法相比，可以减少应用程序的运行时间。这在我们必须对一组 REST API 进行多次请求时很有用，例如在微服务架构中或当我们有网络爬虫任务时。这种方法还允许在我们等待可能很长的网络请求完成时运行其他代码，使我们能够构建更响应式的应用程序。

在本章中，我们将学习一个名为*aiohttp*的异步库，它使得这一点成为可能。这个库使用非阻塞套接字进行网络请求，并为这些请求返回协程，然后我们可以`await`以获取结果。具体来说，我们将学习如何获取我们想要获取内容的数百个 URL 列表，并并发运行所有这些请求。在这样做的时候，我们将检查 asyncio 提供的各种 API 方法，这些方法可以在一次运行多个协程，允许我们在等待所有内容完成后再继续，或者处理结果尽可能快。此外，我们还将了解如何为这些请求设置超时，包括在单个请求级别以及请求组级别。我们还将看到如何根据其他请求的表现取消一组正在进行的请求。这些 API 方法不仅适用于制作网络请求，而且在我们需要并发运行一组协程或任务时也很有用。实际上，我们将在这里使用的函数贯穿整本书，作为 asyncio 开发者，你将广泛使用它们。

## 4.1 介绍 aiohttp

在第二章中，我们提到，初学者在使用 asyncio 时面临的一个问题是尝试将现有的代码与`async`和`await`结合，希望获得性能提升。在大多数情况下，这不会奏效，尤其是在处理网络请求时，因为大多数现有的库都是阻塞的。

制作网络请求的一个流行库是`requests`库。这个库与 asyncio 配合不佳，因为它使用阻塞套接字。这意味着如果我们发起一个请求，它将阻塞运行它的线程，由于 asyncio 是单线程的，我们的整个事件循环将暂停，直到该请求完成。

为了解决这个问题并获得并发性，我们需要使用一个库，该库在套接字层也是非阻塞的。*aiohttp*（异步 HTTP 客户端/服务器，用于 asyncio 和 Python）是解决这个问题的库之一，它使用非阻塞套接字。

aiohttp 是一个开源库，它是 *aio-libs* 项目的一部分，该项目自称为“一套使用高质量构建的基于 asyncio 的库”（见 [`github.com/aio-libs`](https://github.com/aio-libs)）。这个库是一个功能齐全的 Web 客户端，也是一个 Web 服务器，这意味着它可以发起 Web 请求，开发者可以使用它来创建异步 Web 服务器。（该库的文档可在 [`docs.aiohttp.org/`](https://docs.aiohttp.org/) 找到。）在本章中，我们将关注 aiohttp 的客户端部分，但稍后我们将在书中看到如何使用它来构建 Web 服务器。

那么，我们如何开始使用 aiohttp 呢？首先需要学习的是如何发起一个 HTTP 请求。我们首先需要了解一些新的异步上下文管理器的语法。使用这种语法可以使我们干净地获取和关闭 HTTP 会话。作为一个 asyncio 开发者，你将频繁地使用这种语法来异步获取资源，例如数据库连接。

## 4.2 异步上下文管理器

在任何编程语言中，处理必须先打开后关闭的资源，如文件，是常见的。在处理这些资源时，我们需要小心可能抛出的任何异常。这是因为如果我们打开了一个资源并且抛出了异常，我们可能永远不会执行任何清理代码，导致资源泄漏。在 Python 中，使用 `finally` 块处理这个问题很简单。尽管这个例子并不完全符合 Python 风格，我们即使在抛出异常的情况下也可以关闭文件：

```
file = open('example.txt')

try:
    lines = file.readlines()
finally:
    file.close()
```

这解决了在 `file.readlines` 期间发生异常时文件句柄被留下打开的问题。缺点是我们必须记住将所有内容包裹在 `try` `finally` 中，并且我们还需要记住调用以正确关闭我们的资源的方法。对于文件来说，这并不太难做，因为我们只需要记住关闭它们，但我们仍然希望有更可重用的东西，尤其是我们的清理可能比仅仅调用一个方法更复杂。Python 有一个处理这种问题的语言特性，称为 *上下文管理器*。使用它，我们可以将关闭逻辑与 `try/finally` 块一起抽象化：

```
with open(‘example.txt’) as file:
    lines = file.readlines()
```

这种 Pythonic 的文件管理方式要干净得多。如果在 `with` 块中抛出异常，我们的文件将自动关闭。这对于同步资源有效，但如果我们想使用这种语法异步地使用资源呢？在这种情况下，上下文管理器语法将不起作用，因为它设计用于仅与同步 Python 代码一起工作，而不是协程和任务。Python 引入了一个新的语言特性来支持这种用例，称为 *异步上下文管理器*。语法几乎与同步上下文管理器相同，区别在于我们说 `async` `with` 而不是仅仅 `with`。

异步上下文管理器是实现了两个特殊协程方法的类，`__aenter__`，它异步获取资源，以及 `__aexit__`，它关闭该资源*.* `__aexit__` 协程接受几个与任何发生的异常相关的参数，我们将在本章中不进行回顾。

为了完全理解异步上下文管理器，让我们使用第三章中引入的套接字实现一个简单的异步上下文管理器。我们可以将客户端套接字连接视为我们想要管理的资源。当客户端连接时，我们获取客户端连接。一旦我们完成使用，我们就清理并关闭连接。在第三章中，我们使用 `try/finally` 块包装了所有内容，但我们可以实现一个异步上下文管理器来代替这样做。

列表 4.1 等待客户端连接的异步上下文管理器

```
import asyncio
import socket
from types import TracebackType
from typing import Optional, Type

class ConnectedSocket:

    def __init__(self, server_socket):
        self._connection = None
        self._server_socket = server_socket

    async def __aenter__(self):                                      ❶
        print('Entering context manager, waiting for connection')
        loop = asyncio.get_event_loop()
        connection, address = await loop.sock_accept(self._server_socket)
        self._connection = connection
        print('Accepted a connection')
        return self._connection

    async def __aexit__(self,
                        exc_type: Optional[Type[BaseException]],
                        exc_val: Optional[BaseException],
                        exc_tb: Optional[TracebackType]):            ❷
        print('Exiting context manager')
        self._connection.close()
        print('Closed connection')

async def main():
    loop = asyncio.get_event_loop()

    server_socket = socket.socket()
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    server_address = ('127.0.0.1', 8000)
    server_socket.setblocking(False)
    server_socket.bind(server_address)
    server_socket.listen()

    async with ConnectedSocket(server_socket) as connection:         ❸
        data = await loop.sock_recv(connection, 1024)
        print(data)                                                  ❹

asyncio.run(main())
```

❶ 当我们进入 `with` 块时，会调用这个协程。它等待客户端连接，并返回连接。

❷ 当我们退出 `with` 块时，会调用这个协程。在其中，我们清理我们使用的任何资源。在这种情况下，我们关闭连接。

❸ 这调用 `__aenter__` 并等待客户端连接。

❹ 在这个语句之后，`__aenter__` 将执行，我们将关闭我们的连接。

在前面的列表中，我们创建了一个 `ConnectedSocket` 异步上下文管理器。这个类接受一个服务器套接字，并在我们的 `__aenter__` 协程中等待客户端连接。一旦客户端连接，我们就返回该客户端的连接。这使得我们可以在 `async` `with` 语句的 `as` 部分访问该连接。然后，在我们的 `async` `with` 块内部，我们使用该连接等待客户端发送数据。一旦这个块执行完毕，`__aexit__` 协程就会运行并关闭连接。假设客户端使用 Telnet 连接并发送一些测试数据，当运行这个程序时，我们应该看到以下输出：

```
Entering context manager, waiting for connection
Accepted a connection
b'test\r\n'
Exiting context manager
Closed connection
```

aiohttp 广泛使用异步上下文管理器来获取 HTTP 会话和连接，我们将在第五章处理异步数据库连接和事务时使用它。通常，你不需要编写自己的异步上下文管理器，但了解它们的工作原理以及与普通上下文管理器的区别是有帮助的。现在我们已经介绍了上下文管理器和它们的工作方式，让我们使用 aiohttp 来看看如何发起异步网络请求。

### 4.2.1 使用 aiohttp 发起网络请求

我们首先需要安装 aiohttp 库。我们可以通过运行以下命令使用 `pip` 来完成此操作：

```
pip install -Iv aiohttp==3.8.1
```

这将安装 aiohttp 的最新版本（在撰写本文时为 3.8.1）。一旦完成，你就可以开始发起请求了。

aiohttp 以及网络请求通常采用 *会话* 的概念。将会话想象成打开一个新的浏览器窗口。在一个新的浏览器窗口中，你可以连接到任意数量的网页，这些网页可能会发送给你浏览器为你保存的 cookie。使用会话，你可以保持多个连接打开，这些连接随后可以被回收。这被称为连接池。*连接池* 是一个重要的概念，有助于提高我们基于 aiohttp 的应用程序的性能。由于创建连接是资源密集型的，创建可重用的连接池可以减少资源分配成本。会话还会内部保存我们接收到的任何 cookie，尽管如果需要，这个功能可以被关闭。

通常，我们希望利用连接池，因此大多数基于 aiohttp 的应用程序在整个应用程序中运行一个会话。然后，这个会话对象被传递到需要它的方法中。会话对象上有用于发起任何数量网络请求的方法，例如 GET、PUT 和 POST。我们可以通过使用 `async` `with` 语法和 `aiohttp.ClientSession` 异步上下文管理器来创建一个会话。

列表 4.2 发起 aiohttp 网络请求

```
import asyncio
import aiohttp
from aiohttp import ClientSession
from util import async_timed

@async_timed()
async def fetch_status(session: ClientSession, url: str) -> int:
    async with session.get(url) as result:
        return result.status

@async_timed()
async def main():
    async with aiohttp.ClientSession() as session:
        url = 'https:/ / www .example .com'
        status = await fetch_status(session, url)
        print(f'Status for {url} was {status}')

asyncio.run(main())
```

当我们运行这个命令时，我们应该看到输出 `Status` `for` `http:/ / www .example .com was` `200`。在上面的列表中，我们首先在 `async` `with` 块中创建了一个客户端会话 `aiohttp.ClientSession()`。一旦我们有了客户端会话，我们就可以自由地发起任何想要的网络请求。在这种情况下，我们定义了一个便利方法 `fetch_status_code`，它将接受一个会话和一个 URL，并返回给定 URL 的状态码。在这个函数中，我们还有一个 `async` `with` 块，并使用会话对 URL 运行一个 `GET` `HTTP` 请求。这将给我们一个结果，我们可以在 `with` 块中对其进行处理。在这种情况下，我们只是获取状态码并返回。

注意，`ClientSession` 默认会创建最多 100 个连接，这为我们可以发起的并发请求数量提供了一个隐含的上限。要更改此限制，我们可以创建一个 aiohttp `TCPConnector` 的实例，指定最大连接数，并将其传递给 `ClientSession`。要了解更多信息，请查阅 aiohttp 文档：[`docs.aiohttp.org/en/stable/client_advanced.html#connectors`](https://docs.aiohttp.org/en/stable/client_advanced.html#connectors)。

我们将在本章中重复使用 `fetch_status` 函数，所以让我们使这个函数可重用。我们将创建一个名为 `chapter_04` 的 Python 模块，其中包含 `__init__.py` 文件，并包含这个函数。然后，我们将在本章的后续示例中导入它，作为 `from chapter_04 import fetch_status`*.*。

Windows 用户注意事项

目前，aiohttp 在 Windows 上存在一个问题，即使你的应用程序运行正常，你也可能会看到诸如 `RuntimeError:` `Event` `loop` `is` `closed` 这样的错误。更多关于此问题的信息，请参阅 [`github.com/aio-libs/aiohttp/issues/4324`](https://github.com/aio-libs/aiohttp/issues/4324) 和 [`bugs.python.org/issue39232`](https://bugs.python.org/issue39232)。为了解决这个问题，你可以手动管理事件循环，如第二章中所示，使用 `asyncio.get_event_loop().run_until_complete(main())`，或者你可以在调用 `asyncio.run(main())` 之前，通过调用 `asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())` 将事件循环策略更改为 Windows 选择器事件循环策略。

### 4.2.2 使用 aiohttp 设置超时

之前我们看到，我们可以通过使用 `asyncio.wait_for` 来指定可等待对象的超时。这同样适用于设置 aiohttp 请求的超时，但设置超时的一种更干净的方法是使用 aiohttp 提供的内置功能。

默认情况下，aiohttp 的超时时间为五分钟，这意味着没有任何单个操作应该超过这个时间。这是一个较长的超时时间，许多应用程序开发者可能希望将其设置得更低。我们可以在会话级别指定超时，这将适用于每个操作，或者在请求级别指定超时，这提供了更细粒度的控制。

我们可以使用 aiohttp 特定的 `ClientTimeout` *数据结构* 来指定超时。这个结构不仅允许我们为整个请求指定秒数总超时，还允许我们设置建立连接或读取数据的超时。让我们通过为我们的会话和单个请求指定超时来查看如何使用它。

列表 4.3 使用 aiohttp 设置超时

```
import asyncio
import aiohttp
from aiohttp import ClientSession

async def fetch_status(session: ClientSession,
                       url: str) -> int:
    ten_millis = aiohttp.ClientTimeout(total=.01)
    async with session.get(url, timeout=ten_millis) as result:
        return result.status

async def main():
    session_timeout = aiohttp.ClientTimeout(total=1, connect=.1)
    async with aiohttp.ClientSession(timeout=session_timeout) as session:
        await fetch_status(session, 'https:/ / example .com')

asyncio.run(main())
```

在前面的列表中，我们设置了两个超时。第一个超时是在客户端会话级别。在这里，我们设置了一个总超时时间为 1 秒，并明确设置了一个连接超时时间为 100 毫秒。然后，在`fetch_status`中，我们覆盖了这一点，为我们的`get`请求设置了一个总超时时间为 10 毫秒。在这种情况下，如果我们的请求到 example.com 需要超过 10 毫秒，当我们`await` `fetch_status`时，将引发一个`asyncio.TimeoutError`。在这个例子中，10 毫秒应该足够让请求到 example.com 完成，所以我们不太可能看到异常。如果您想检查这个异常，请将 URL 更改为下载时间比 10 毫秒长一点的页面。

这些示例向我们展示了 aiohttp 的基础。然而，仅通过 asyncio 运行单个请求并不会提高我们应用程序的性能。当我们并发运行多个网络请求时，我们才会看到真正的益处。

## 4.3 再次探讨并发运行任务

在本书的前几章中，我们学习了如何创建多个任务以并发运行协程。为此，我们使用了`asyncio.create_task`，然后像下面这样等待任务：

```
import asyncio

async def main() -> None:
    task_one = asyncio.create_task(delay(1))
    task_two = asyncio.create_task(delay(2))

    await task_one
    await task_two
```

这适用于像之前的例子那样的简单情况，其中我们想要并发启动一个或两个协程。然而，在一个可能同时进行数百、数千甚至更多网络请求的世界里，这种风格会变得冗长且混乱。

我们可能会倾向于使用`for`循环或列表推导式来使这个过程更加流畅，如下面的列表所示。然而，如果编写不当，这种方法可能会引起问题。

列表 4.4 使用列表推导式错误地使用任务

```
import asyncio
from util import async_timed, delay

@async_timed()
async def main() -> None:
    delay_times = [3, 3, 3]
    [await asyncio.create_task(delay(seconds)) for seconds in delay_times]

asyncio.run(main())
```

由于我们理想情况下希望`delay`任务能够并发运行，我们预计主方法大约在 3 秒内完成。然而，在这种情况下，运行时间达到了 9 秒，因为所有操作都是顺序执行的：

```
starting <function main at 0x10f14a550> with args () {}
starting <function delay at 0x10f7684c0> with args (3,) {}
sleeping for 3 second(s)
finished sleeping for 3 second(s)
finished <function delay at 0x10f7684c0> in 3.0008 second(s)
starting <function delay at 0x10f7684c0> with args (3,) {}
sleeping for 3 second(s)
finished sleeping for 3 second(s)
finished <function delay at 0x10f7684c0> in 3.0009 second(s)
starting <function delay at 0x10f7684c0> with args (3,) {}
sleeping for 3 second(s)
finished sleeping for 3 second(s)
finished <function delay at 0x10f7684c0> in 3.0020 second(s)
finished <function main at 0x10f14a550> in 9.0044 second(s)
```

这里的问题很微妙。这是由于我们在创建任务后立即使用了`await`。这意味着对于每个我们创建的`delay`任务，我们都会暂停列表推导式和主协程，直到该`delay`任务完成。在这种情况下，我们将在任何给定时间只运行一个任务，而不是并发运行多个任务。修复方法是简单的，尽管有点冗长。我们可以在一个列表推导式中创建任务，并在第二个中`await`。这可以让一切并发运行。

列表 4.5 使用列表推导式并发使用任务

```
import asyncio
from util import async_timed, delay

@async_timed()
async def main() -> None:
    delay_times = [3, 3, 3]
    tasks = [asyncio.create_task(delay(seconds)) for seconds in delay_times]
    [await task for task in tasks]

asyncio.run(main())
```

这段代码在`tasks`列表中一次性创建了多个任务。一旦我们创建了所有任务，我们就在一个单独的列表推导式中等待它们的完成。这是因为`create_task`会立即返回，我们不会在所有任务创建之前进行任何等待。这确保了它只需要最多`delay_times`中的最大暂停时间，从而运行时间大约为 3 秒：

```
starting <function main at 0x10d4e1550> with args () {}
starting <function delay at 0x10daff4c0> with args (3,) {}
sleeping for 3 second(s)
starting <function delay at 0x10daff4c0> with args (3,) {}
sleeping for 3 second(s)
starting <function delay at 0x10daff4c0> with args (3,) {}
sleeping for 3 second(s)
finished sleeping for 3 second(s)
finished <function delay at 0x10daff4c0> in 3.0029 second(s)
finished sleeping for 3 second(s)
finished <function delay at 0x10daff4c0> in 3.0029 second(s)
finished sleeping for 3 second(s)
finished <function delay at 0x10daff4c0> in 3.0029 second(s)
finished <function main at 0x10d4e1550> in 3.0031 second(s)
```

虽然这做到了我们想要的事情，但仍然存在一些缺点。第一个缺点是它由多行代码组成，我们必须明确记住将任务创建与 `await` 分离。第二个缺点是不灵活，如果我们的协程比其他协程先完成，我们将被困在第二个列表解析中，等待所有其他协程完成。虽然这在某些情况下可能是可以接受的，但我们可能希望更加响应，一旦结果到达就处理它们。第三个，也是潜在的最大问题是异常处理。如果我们的协程中有一个异常，当我们在 `await` 失败的任务时，它将被抛出。这意味着我们无法处理任何成功完成的任务，因为那个异常将停止我们的执行。

asyncio 提供了一些便利函数来处理所有这些情况以及更多。当并发运行多个任务时，建议使用这些函数。在接下来的几节中，我们将查看其中的一些，并检查如何在并发发出多个网络请求的上下文中使用它们。

## 4.4 使用 gather 并发运行请求

一个广泛使用的 asyncio API，用于并发运行可等待对象的是 `asyncio.gather`。这个函数接受一个可等待对象的序列，并允许我们一行代码中并发运行它们。如果我们传递的可等待对象中有一个是协程，`gather` 将自动将其包装在一个任务中，以确保它并发运行。这意味着我们不需要像上面那样单独使用 `asyncio.create_task` 将所有内容包装起来。

`asyncio.gather` 返回一个可等待对象。当我们将其用于 `await` 表达式中时，它将暂停，直到我们传递给它的所有可等待对象都完成。一旦我们传递的所有内容都完成，`asyncio.gather` 将返回一个包含完成结果的列表。

我们可以使用这个函数并发运行我们想要的任意数量的网络请求。为了说明这一点，让我们看一个例子，我们同时发出 1,000 个请求，并获取每个响应的状态码。我们将使用 `@async_timed` 装饰器装饰我们的主协程，以便我们知道事情花费了多长时间。

列表 4.6 使用 gather 并发运行请求

```
import asyncio
import aiohttp
from aiohttp import ClientSession
from chapter_04 import fetch_status
from util import async_timed

@async_timed()
async def main():
    async with aiohttp.ClientSession() as session:
        urls = ['https:/ / example .com' for _ in range(1000)]
        requests = [fetch_status(session, url) for url in urls]   ❶
        status_codes = await asyncio.gather(*requests)            ❷
        print(status_codes)

asyncio.run(main())
```

❶ 为我们想要发出的每个请求生成一个协程列表。

❷ 等待所有请求完成。

在前面的列表中，我们首先生成一个我们想要从中检索状态码的 URL 列表；为了简单起见，我们将反复请求 example.com。然后，我们取出这个 URL 列表，调用`fetch_status_code`来生成一个协程列表，然后我们将这些协程传递给`gather`。这将每个协程包装在一个任务中，并开始并发运行它们。当我们执行此代码时，我们会看到 1,000 条消息打印到标准输出，表示`fetch_status_code`协程依次启动，表明有 1,000 个请求并发启动。随着结果的到来，我们会看到类似`finished` `<function` `fetch_status_code` `at` `0x10f3fe3a0>` `in` `0.5453` `second(s)`的消息。一旦我们检索到我们请求的所有 URL 的内容，我们就会看到状态码开始打印出来。这个过程很快，取决于互联网连接和机器的速度，这个脚本可以在 500-600 毫秒内完成。

那么，这与同步操作相比如何呢？很容易通过在调用`fetch_status_code`时使用`await`来修改主函数，使其在每个请求上阻塞。这将使每个 URL 的主协程暂停，从而有效地使操作同步：

```
@async_timed()
async def main():
    async with aiohttp.ClientSession() as session:
        urls = ['https:/ / example .com' for _ in range(1000)]
        status_codes = [await fetch_status_code(session, url) for url in urls]
        print(status_codes)
```

如果我们运行这个，我们会注意到事情会花费更长的时间。我们还会注意到，与得到 1,000 条`starting` `function` `fetch_status_code`消息后跟 1,000 条`finished` `function` `fetch_status_code`消息的情况不同，每个请求都会显示类似以下的内容：

```
starting <function fetch_status_code at 0x10d95b310>
finished <function fetch_status_code at 0x10d95b310> in 0.01884 second(s)
```

这表明请求是依次发生的，等待每个`fetch_status_code`调用完成后再进行下一个请求。那么，这比使用我们的异步版本慢多少？虽然这取决于你的互联网连接和运行此代码的机器，但顺序运行可能需要大约 18 秒才能完成。与我们的异步版本相比，后者大约需要 600 毫秒，后者运行速度提高了 33 倍。

值得注意的是，我们传递给每个可等待对象的每个结果可能不会以确定性的顺序完成。例如，如果我们按顺序将协程`a`和`b`传递给`gather`，`b`可能会在`a`之前完成。`gather`的一个不错的特点是，无论我们的可等待对象何时完成，我们都保证结果将以我们传递它们的顺序返回。让我们通过查看我们刚刚用`delay`函数描述的场景来演示这一点。

列表 4.7 可等待对象完成顺序混乱

```
import asyncio
from util import delay

async def main():
    results = await asyncio.gather(delay(3), delay(1))
    print(results)

asyncio.run(main())
```

在前面的列表中，我们向 `gather` 传递了两个协程。第一个需要 3 秒钟完成，第二个需要 1 秒钟。我们可能期望这个结果为 `[1,` `3]`，因为我们的 1 秒钟协程在 3 秒钟协程之前完成，但实际结果是 `[3,` `1]` — 我们传递内容的顺序。`gather` 函数即使在后台存在固有的非确定性情况下，也能保持结果排序的确定性。在后台，`gather` 使用一种特殊的 `future` 实现来完成这个任务。对于好奇的读者，查看 `gather` 的源代码可以是一个了解许多 asyncio API 是如何使用 futures 构建的有益方式。

在上面的示例中，假设没有任何请求会失败或抛出异常。这对于“顺利路径”来说效果很好，但当一个请求失败时会发生什么呢？

### 4.4.1 使用 `gather` 处理异常

当然，当我们发起一个网络请求时，我们并不总是能得到一个返回值；我们可能会遇到异常。由于网络可能不可靠，可能出现不同的故障情况。例如，我们可能传递了一个无效的地址，或者由于网站已被关闭而变得无效。我们连接的服务器也可能关闭或拒绝我们的连接。

`asyncio.gather` 函数提供了一个可选参数 `return_exceptions`，它允许我们指定如何处理 `awaitables` 中的异常。`return_exceptions` 是一个布尔值；因此，我们可以从以下两种行为中选择：

+   `return_exceptions=False` — 这是 `gather` 的默认值。在这种情况下，如果我们的任何协程抛出异常，当我们在 `await` 它时，`gather` 调用也会抛出那个异常。然而，尽管我们的一个协程失败了，但其他协程并没有被取消，只要我们处理了异常，或者异常没有导致事件循环停止并取消任务，它们将继续运行。

+   `return_exceptions=True` — 在这种情况下，当我们在 `await` `gather` 时，`gather` 将将任何异常作为它返回的结果列表的一部分。`gather` 调用本身不会抛出任何异常，我们可以按我们的意愿处理所有异常。

为了说明这些选项是如何工作的，让我们将我们的 URL 列表更改为包含一个无效的网址。这将导致当我们尝试发起请求时，aiohttp 会抛出一个异常。然后我们将这个异常传递给 `gather`，并查看每个 `return_exceptions` 的行为：

```
@async_timed()
async def main():
    async with aiohttp.ClientSession() as session:
        urls = ['https:/ / example .com', 'python:/ / example .com']
        tasks = [fetch_status_code(session, url) for url in urls]
        status_codes = await asyncio.gather(*tasks)
        print(status_codes)
```

如果我们将我们的 URL 列表更改为上述内容，对 `'python:// example .com'` 的请求将失败，因为这个 URL 是无效的。由于这个原因，我们的 `fetch_status_code` 协程将抛出一个 `AssertionError`，这意味着 `python:/ /` 并不转换为一个端口。当我们在 `await` 我们的 `gather` 协程时，这个异常将被抛出。如果我们运行这个程序并查看输出，我们会看到我们的异常被抛出，但也会看到我们的其他请求继续运行（为了简洁，我们已移除详细的跟踪信息）：

```
starting <function main at 0x107f4a4c0> with args () {}
starting <function fetch_status_code at 0x107f4a3a0>
starting <function fetch_status_code at 0x107f4a3a0>
finished <function fetch_status_code at 0x107f4a3a0> in 0.0004 second(s)
finished <function main at 0x107f4a4c0> in 0.0203 second(s)
finished <function fetch_status_code at 0x107f4a3a0> in 0.0198 second(s)
Traceback (most recent call last):
  File "gather_exception.py", line 22, in <module>
    asyncio.run(main())
AssertionError

Process finished with exit code 1
```

如果 `asyncio.gather` 失败，它不会取消任何其他正在运行的任务。这可能对许多用例来说是可接受的，但这是 `gather` 的缺点之一。我们将在本章后面看到如何取消并发运行的任务。

上述代码的另一个潜在问题是，如果发生多个异常，我们只能在 `await` `gather` 时看到第一个发生的异常。我们可以通过使用 `return_exceptions=True` 来修复这个问题，这将返回我们在运行协程时遇到的全部异常。然后我们可以过滤掉任何异常，并按需处理它们。让我们通过检查无效 URL 的前一个示例来了解这是如何工作的：

```
@async_timed()
async def main():
    async with aiohttp.ClientSession() as session:
        urls = ['https:/ / example .com', 'python:/ / example .com']
        tasks = [fetch_status_code(session, url) for url in urls]
        results = await asyncio.gather(*tasks, return_exceptions=True)

        exceptions = [res for res in results if isinstance(res, Exception)]
        successful_results = [res for res in results if not isinstance(res, Exception)]

        print(f'All results: {results}')
        print(f'Finished successfully: {successful_results}')
        print(f'Threw exceptions: {exceptions}')
```

当运行此代码时，请注意没有抛出异常，我们得到了 `gather` 返回的列表中所有成功的和失败的异常。然后我们过滤掉所有异常实例，以检索成功的响应列表，结果如下：

```
All results: [200, AssertionError()]
Finished successfully: [200]
Threw exceptions: [AssertionError()]
```

这解决了无法看到协程抛出的所有异常的问题。现在我们不再需要显式地使用 `try` `catch` 块来处理任何异常，因为我们不再在 `await` 时抛出异常。尽管我们仍然必须从成功的结果中过滤掉异常，但 API 并不完美。

`gather` 有几个缺点。第一个，前面已经提到，就是如果其中一个任务抛出异常，取消我们的任务并不容易。想象一下，如果我们向同一个服务器发送请求，如果一个请求失败，所有其他请求也会失败，比如达到速率限制。在这种情况下，我们可能想要取消请求以释放资源，但这并不容易做到，因为我们的协程在后台被任务封装。

第二个问题是，我们必须等待所有协程完成，我们才能处理我们的结果。如果我们想在结果完成时立即处理它们，这会引发一个问题。例如，如果我们有一个请求需要 100 毫秒，但另一个请求持续 20 秒，我们将在处理只花费 100 毫秒完成的请求之前，被卡在等待 20 秒。

asyncio 提供了 API，使我们能够解决这两个问题。让我们首先看看如何处理结果一出现就进行处理的问题。

## 4.5 在请求完成时处理请求

虽然 `asyncio.gather` 在许多情况下都能正常工作，但它有一个缺点，那就是它需要在所有可等待对象完成之前等待，才允许访问任何结果。如果我们希望一有结果就处理它们，这会成为一个问题。如果我们有一些可等待对象可以快速完成，而有一些可能需要一些时间，那么 `gather` 等待所有东西完成也会成为一个问题。这可能导致我们的应用程序变得无响应；想象一下，一个用户发出了 100 个请求，其中两个很慢，但其余的很快完成。如果一旦请求开始完成，我们就能向用户输出一些信息，那会很好。

为了处理这种情况，`asyncio` 提供了一个名为 `as_completed` 的 API 函数。此方法接受一个可等待对象的列表，并返回一个 future 的迭代器。然后我们可以遍历这些 future，等待每一个。当 `await` 表达式完成时，我们将从所有我们的可等待对象中检索第一个完成的协程的结果。这意味着我们将在结果可用时立即处理它们，但由于我们没有关于哪个请求将首先完成的保证，因此现在没有结果的确定性排序。

为了展示这是如何工作的，让我们模拟一个情况，其中一个请求很快完成，而另一个需要更多时间。我们将在 `fetch_status` 函数中添加一个 `delay` 参数，并调用 `asyncio.sleep` 来模拟一个长时间请求，如下所示：

```
async def fetch_status(session: ClientSession,
                       url: str,
                       delay: int = 0) -> int:
    await asyncio.sleep(delay)
    async with session.get(url) as result:
        return result.status
```

然后，我们将使用一个 `for` 循环来遍历 `as_completed` 返回的迭代器。

列表 4.8 使用 as_completed

```
import asyncio
import aiohttp
from aiohttp import ClientSession
from util import async_timed
from chapter_04 import fetch_status

@async_timed()
async def main():
    async with aiohttp.ClientSession() as session:
        fetchers = [fetch_status(session, 'https:/ / www.example .com', 1),
                    fetch_status(session, 'https:/ / www.example .com', 1),
                    fetch_status(session, 'https:/ / www.example .com', 10)]

        for finished_task in asyncio.as_completed(fetchers):
            print(await finished_task)

asyncio.run(main())
```

在前面的列表中，我们创建了三个协程——两个需要大约 1 秒来完成，一个将需要 10 秒。然后我们将这些传递给 `as_completed`。在底层，每个协程都被包装在一个任务中并开始并发运行。该协程立即返回一个迭代器，开始循环。当我们进入 `for` 循环时，我们遇到 `await` `finished_task`。在这里我们暂停执行并等待第一个结果到来。在这种情况下，我们的第一个结果在 1 秒后到来，我们打印状态码。然后我们再次遇到 `await` `result`，由于我们的请求是并发运行的，我们应该几乎立即看到第二个结果。最后，我们的 10 秒请求将完成，循环将结束。执行此操作将给出以下输出：

```
starting <function fetch_status at 0x10dbed4c0>
starting <function fetch_status at 0x10dbed4c0>
starting <function fetch_status at 0x10dbed4c0>
finished <function fetch_status at 0x10dbed4c0> in 1.1269 second(s)
200
finished <function fetch_status at 0x10dbed4c0> in 1.1294 second(s)
200
finished <function fetch_status at 0x10dbed4c0> in 10.0345 second(s)
200
finished <function main at 0x10dbed5e0> in 10.0353 second(s)
```

总体来说，遍历 `result_iterator` 仍然需要大约 10 秒，就像我们使用 `asyncio.gather` 一样；然而，我们能够在第一个请求完成时立即执行代码来打印其结果。这给了我们额外的时间来处理第一个成功完成的协程的结果，同时其他协程仍在等待完成，这使得我们的应用程序在任务完成时更加响应。

此函数还提供了更好的异常处理控制。当一个任务抛出异常时，我们将在它发生时处理它，因为异常是在我们 `await` `future` 时抛出的。

### 4.5.1 使用 as_completed 的超时

任何基于 Web 的请求都有可能花费很长时间。服务器可能正承受着沉重的资源负载，或者我们可能有一个糟糕的网络连接。之前，我们看到了如何为特定请求添加超时，但如果我们想为一组请求设置超时怎么办？`as_completed` 函数通过提供一个可选的超时参数来支持这种用例，这允许我们指定秒数。这将跟踪 `as_completed` 调用所花费的时间；如果它超过了超时时间，当我们在迭代器中 `await` 它时，每个可等待对象都会抛出一个 `TimeoutException`。

为了说明这一点，让我们以之前的例子为基础，创建两个需要 10 秒才能完成的请求和一个需要 1 秒的请求。然后，我们在 `as_completed` 上设置 2 秒的超时。一旦我们完成循环，我们将打印出所有当前正在运行的任务。

列表 4.9 在 as_completed 上设置超时

```
import asyncio
import aiohttp
from aiohttp import ClientSession
from util import async_timed
from chapter_04 import fetch_status

@async_timed()
async def main():
    async with aiohttp.ClientSession() as session:
        fetchers = [fetch_status(session, 'https:/ / example .com', 1),
                    fetch_status(session, 'https:/ / example .com', 10),
                    fetch_status(session, 'https:/ / example .com', 10)]

        for done_task in asyncio.as_completed(fetchers, timeout=2):
            try:
                result = await done_task
                print(result)
            except asyncio.TimeoutError:
                print('We got a timeout error!')

        for task in asyncio.tasks.all_tasks():
            print(task)

asyncio.run(main())
```

当我们运行这个程序时，我们会注意到第一次抓取的结果，2 秒后，我们会看到两个超时错误。我们还会看到还有两个抓取仍在运行，输出类似于以下内容：

```
starting <function main at 0x109c7c430> with args () {}
200
We got a timeout error!
We got a timeout error!
finished <function main at 0x109c7c430> in 2.0055 second(s)
<Task pending name='Task-2' coro=<fetch_status_code()>>
<Task pending name='Task-1' coro=<main>>
<Task pending name='Task-4' coro=<fetch_status_code()>>
```

`as_completed` 在尽可能快地获取结果方面表现良好，但也有一些缺点。第一个缺点是，虽然我们随着结果的出现而获取结果，但由于顺序是完全非确定的，没有简单的方法可以看到我们正在等待哪个协程或任务。如果我们不关心顺序，这可能没问题，但如果我们需要以某种方式将结果关联到请求，我们就会面临挑战。

第二个缺点是，使用超时，虽然我们会正确地抛出异常并继续执行，但任何创建的任务仍然会在后台运行。由于很难确定哪些任务仍在运行，如果我们想取消它们，我们就会面临另一个挑战。如果这些问题是我们需要处理的，那么我们就需要更细粒度的知识，了解哪些可等待对象已经完成，哪些还没有。为了处理这种情况，asyncio 提供了另一个 API 函数，称为 `wait`。

## 4.6 使用 wait 进行更细粒度的控制

`gather` 和 `as_completed` 的一个缺点是，当我们遇到异常时，没有简单的方法来取消已经运行的任务。这在许多情况下可能没问题，但想象一下这样的用例：我们进行了几个协程调用，如果第一个调用失败，其余的也会失败。这种情况的一个例子是将无效参数传递给 Web 请求或达到 API 速率限制。这可能会引起性能问题，因为我们可能会消耗比所需更多的资源。我们注意到 `as_completed` 的另一个缺点是，由于迭代顺序是非确定的，很难跟踪确切哪个任务已经完成。

`asyncio`中的`wait`类似于`gather`，它提供了更具体的控制来处理这些情况。此方法有几个选项可供选择，具体取决于我们何时想要结果。此外，此方法返回两个集合：一个集合包含已完成任务的结果或异常，另一个集合包含仍在运行的任务。此函数还允许我们指定一个与其他 API 方法操作不同的超时时间；它不会抛出异常。当需要时，此函数可以解决我们之前使用其他`asyncio` API 函数时遇到的一些问题。

`wait`的基本签名是一个可等待对象列表，后面跟着一个可选的超时时间和一个可选的`return_when`字符串。这个字符串有几个预定义的值，我们将对其进行检查：`ALL_COMPLETED`、`FIRST_EXCEPTION`和`FIRST_COMPLETED`。它默认为`ALL_COMPLETED`。虽然截至本文写作时，`wait`接受一个可等待对象列表，但在未来的 Python 版本中，它将只接受`task`对象。我们将在本节末尾看到原因，但为了这些代码示例，作为最佳实践，我们将所有协程包装在任务中。

### 4.6.1 等待所有任务完成

如果没有指定`return_when`，则此选项是默认行为，并且它在行为上与`asyncio.gather`最接近，尽管它有一些差异。如前所述，使用此选项将在返回之前等待所有任务完成。让我们将此应用于我们的并发执行多个网络请求的示例，以了解此函数的工作方式。

列表 4.10 检查`wait`的默认行为

```
import asyncio
import aiohttp
from aiohttp import ClientSession
from util import async_timed
from chapter_04 import fetch_status

@async_timed()
async def main():
    async with aiohttp.ClientSession() as session:
        fetchers = \
            [asyncio.create_task(fetch_status(session, 'https:/ /example.com')),
             asyncio.create_task(fetch_status(session, 'https:/ /example.com'))]
        done, pending = await asyncio.wait(fetchers)

        print(f'Done task count: {len(done)}')
        print(f'Pending task count: {len(pending)}')

        for done_task in done:
            result = await done_task
            print(result)

asyncio.run(main())
```

在前面的列表中，我们通过向`wait`传递协程列表来并发运行两个网络请求。当我们`await``wait`时，一旦所有请求完成，它将返回两个集合：一个是所有已完成的任务集合，另一个是仍在运行的任务集合。`done`集合包含所有成功完成或抛出异常的任务。`pending`集合包含所有尚未完成的任务。在这个例子中，因为我们使用了`ALL_COMPLETED`选项，所以`pending`集合始终为零，因为`asyncio.wait`不会在所有内容完成之前返回。这将给我们以下输出：

```
starting <function main at 0x10124b160> with args () {}
Done task count: 2
Pending task count: 0
200
200
finished <function main at 0x10124b160> in 0.4642 second(s)
```

如果我们的请求之一抛出异常，它不会像`asyncio.gather`那样在`asyncio.wait`调用中抛出。在这个例子中，我们将像之前一样得到`done`和`pending`集合，但直到我们`await`失败的任务，我们才看不到异常。

使用这种范式，我们有几种处理异常的方法。我们可以使用`await`并让异常抛出，我们可以使用`await`并在`try``except`块中包装它来处理异常，或者我们可以使用`task.result()`和`task.exception()`方法。我们可以安全地调用这些方法，因为`done`集中的任务保证是已完成的任务；如果它们没有调用这些方法，那么将产生异常。

假设我们不想抛出异常并使我们的应用程序崩溃。相反，如果我们有任务的结果，我们希望打印任务的结果，如果有异常，则记录错误。在这种情况下，使用 `Task` 对象的方法是合适的解决方案。让我们看看如何使用这两个 `Task` 方法来处理异常。

列表 4.11 使用 wait 的异常

```
import asyncio
import logging

@async_timed()
async def main():
    async with aiohttp.ClientSession() as session:
        good_request = fetch_status(session, 'https:/ / www .example .com')
        bad_request = fetch_status(session, 'python:/ /bad')

        fetchers = [asyncio.create_task(good_request),
                    asyncio.create_task(bad_request)]

        done, pending = await asyncio.wait(fetchers)

        print(f'Done task count: {len(done)}')
        print(f'Pending task count: {len(pending)}')

        for done_task in done:
            # result = await done_task will throw an exception
            if done_task.exception() is None:
                print(done_task.result())
            else:
                logging.error("Request got an exception",
                              exc_info=done_task.exception())

asyncio.run(main())
```

使用 `done_task.exception()` 将检查我们是否有异常。如果没有，我们可以继续使用 `done_task` 的 `result` 方法来获取结果。在这里执行 `result` `=` `await` `done_task` 也是安全的，尽管它可能会抛出异常，这可能不是我们想要的。如果异常不是 `None`，那么我们知道可等待对象有异常，我们可以按需处理它。在这里，我们只是打印出异常的堆栈跟踪。运行此操作将产生类似于以下输出的结果（为了简洁，我们已删除冗长的跟踪信息）：

```
starting <function main at 0x10401f1f0> with args () {}
Done task count: 2
Pending task count: 0
200
finished <function main at 0x10401f1f0> in 0.12386679649353027 second(s)
ERROR:root:Request got an exception
Traceback (most recent call last):
AssertionError
```

### 4.6.2 监视异常

`ALL_COMPLETED` 的缺点与我们在 `gather` 中看到的缺点类似。在我们等待其他协程完成时，我们可能会有任何数量的异常，但我们直到所有任务完成才看不到。如果我们因为一个异常而想取消其他正在运行的任务，这可能会成为一个问题。我们可能还希望立即处理任何错误，以确保响应性并继续等待其他协程完成。

为了支持这些用例，`wait` 支持了 `FIRST_EXCEPTION` 选项。当我们使用此选项时，我们将根据我们的任务是否抛出异常获得两种不同的行为。

没有来自任何可等待对象的异常

如果我们的任务中没有异常，那么此选项与 `ALL_COMPLETED` 等效。我们将等待所有任务完成，然后 `done` 集合将包含所有完成的任务，而 `pending` 集合将为空。

来自任务的一个或多个异常

如果任何任务抛出异常，一旦抛出异常，`wait` 将立即返回。`done` 集合将包含所有成功完成的协程以及带有异常的协程。在这种情况下，`done` 集合至少保证有一个失败的任务，但也可能包含成功完成的任务。`pending` 集合可能为空，但也可能包含仍在运行的任务。然后我们可以使用这个 `pending` 集合来管理当前正在运行的任务，就像我们希望的那样。

为了说明 `wait` 在这些场景中的行为，看看当我们有几个长时间运行的 Web 请求，我们希望在其中一个协程立即因异常失败时取消这些请求会发生什么。

列表 4.12 在异常发生时取消正在运行的任务

```
import aiohttp
import asyncio
import logging
from chapter_04 import  fetch_status
from util import async_timed

@async_timed()
async def main():
    async with aiohttp.ClientSession() as session:
        fetchers = \
            [asyncio.create_task(fetch_status(session, 'python:/ / bad.com')),
             asyncio.create_task(fetch_status(session, 'https:/ / www.example
                                              .com', delay=3)),
             asyncio.create_task(fetch_status(session, 'https:/ / www.example
                                              .com', delay=3))]

        done, pending = await asyncio.wait(fetchers, return_when=asyncio.FIRST_EXCEPTION)

        print(f'Done task count: {len(done)}')
        print(f'Pending task count: {len(pending)}')
        for done_task in done:
            if done_task.exception() is None:
                print(done_task.result())
            else:
                logging.error("Request got an exception",
                              exc_info=done_task.exception())

        for pending_task in pending:
            pending_task.cancel()

asyncio.run(main())
```

在前面的列表中，我们发出一个错误请求和两个正确请求；每个请求持续 3 秒。当我们等待`wait`语句时，我们几乎立即返回，因为我们的错误请求立即出错。然后我们遍历`done`任务。在这种情况下，`done`集合中只有一个任务，因为我们的第一个请求立即以异常结束。为此，我们将执行打印异常的分支。

`pending`集合将有两个元素，因为我们有两个请求，每个请求大约需要 3 秒来运行，我们的第一个请求几乎立即失败。由于我们希望停止这些请求的运行，我们可以调用它们的`cancel`方法。这将给我们以下输出：

```
starting <function main at 0x105cfd280> with args () {}
Done task count: 1
Pending task count: 2
finished <function main at 0x105cfd280> in 0.0044 second(s)
ERROR:root:Request got an exception
```

注意：我们的应用程序运行时间几乎为零，因为我们迅速反应到我们的一个请求抛出了异常；使用此选项的强大之处在于我们实现了快速失败行为，迅速对出现的问题做出反应。

### 4.6.3：按完成顺序处理结果

`ALL_COMPLETED`和`FIRST_EXCEPTION`的缺点是，在协程成功且没有抛出异常的情况下，我们必须等待所有协程完成。根据用例，这可能是可以接受的，但如果我们处于希望一成功完成就响应协程的情况，我们就无计可施了。

在我们希望一完成就响应结果的情况下，我们可以使用`as_completed`；然而，`as_completed`的问题是没有简单的方法可以看到哪些任务仍在进行中，哪些任务已经完成。我们只能通过迭代器一次获取一个。

好消息是`return_when`参数接受一个`FIRST_COMPLETED`选项。这个选项将使`wait`协程一有至少一个结果就返回。这可能是一个失败的协程或成功运行的协程。然后我们可以根据我们的用例取消其他正在运行的协程或调整要继续运行的协程。让我们使用这个选项来发出几个网络请求并处理第一个完成的请求。

列表 4.13：按完成顺序处理

```
import asyncio
import aiohttp
from util import async_timed
from chapter_04 import fetch_status

@async_timed()
async def main():
    async with aiohttp.ClientSession() as session:
        url = 'https:/ / www .example .com'
        fetchers = [asyncio.create_task(fetch_status(session, url)),
                    asyncio.create_task(fetch_status(session, url)),
                    asyncio.create_task(fetch_status(session, url))]

        done, pending = await asyncio.wait(fetchers, return_when=asyncio.FIRST_COMPLETED)

        print(f'Done task count: {len(done)}')
        print(f'Pending task count: {len(pending)}')

        for done_task in done:
            print(await done_task)

asyncio.run(main())
```

在前面的列表中，我们并发启动了三个请求。我们的`wait`协程将在任何这些请求完成时返回。这意味着`done`将有一个完成的请求，而`pending`将包含仍在运行的内容，输出如下：

```
starting <function main at 0x10222f1f0> with args () {}
Done task count: 1
Pending task count: 2
200
finished <function main at 0x10222f1f0> in 0.1138 second(s)
```

这些请求几乎可以同时完成，所以我们也可能看到输出显示有两个或三个任务已经完成。尝试多次运行这个列表，看看结果如何变化。

这种方法让我们可以在第一个任务完成时立即做出响应。如果我们想像 `as_completed` 一样处理所有结果，该怎么办？上述示例可以轻松地循环 `pending` 任务，直到它们为空。这将给我们带来类似于 `as_completed` 的行为，好处是，在每一步我们都能确切地知道哪些任务已完成，哪些任务仍在运行。

列表 4.14 处理所有结果，随着它们的到来

```
import asyncio
import aiohttp
from chapter_04 import fetch_status
from util import async_timed

@async_timed()
async def main():
    async with aiohttp.ClientSession() as session:
        url = 'https:/ / www .example .com'
        pending = [asyncio.create_task(fetch_status(session, url)),
                   asyncio.create_task(fetch_status(session, url)),
                   asyncio.create_task(fetch_status(session, url))]

        while pending:
            done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)

            print(f'Done task count: {len(done)}')
            print(f'Pending task count: {len(pending)}')

            for done_task in done:
                print(await done_task)

asyncio.run(main())
```

在前面的列表中，我们创建了一个名为 `pending` 的集合，并将其初始化为我们想要运行的协程。我们循环，直到 `pending` 集合中有项目，并在每次迭代中调用 `wait`。一旦我们从 `wait` 获得结果，我们就更新 `done` 和 `pending` 集合，然后打印出任何 `done` 任务。这将给我们带来类似于 `as_completed` 的行为，区别在于我们更好地了解哪些任务已完成，哪些任务仍在运行。运行此代码，我们将看到以下输出：

```
starting <function main at 0x10d1671f0> with args () {}
Done task count: 1
Pending task count: 2
200
Done task count: 1
Pending task count: 1
200
Done task count: 1
Pending task count: 0
200
finished <function main at 0x10d1671f0> in 0.1153 second(s)
```

由于请求函数可能很快完成，以至于所有请求同时完成，所以我们看到类似以下输出的情况也是可能的：

```
starting <function main at 0x1100f11f0> with args () {}
Done task count: 3
Pending task count: 0
200
200
200
finished <function main at 0x1100f11f0> in 0.1304 second(s)
```

### 4.6.4 处理超时

除了允许我们对协程完成的方式有更细粒度的控制外，`wait` 还允许我们设置超时时间来指定所有可等待对象完成所需的时间。为了启用此功能，我们可以使用期望的最大秒数设置 `timeout` 参数。如果我们超过了这个超时时间，`wait` 将返回 `done` 和 `pending` 任务集。与之前在 `wait_for` 和 `as_completed` 中看到的不同，`wait` 中的超时行为有几个差异。

协程不会被取消

当我们使用 `wait_for` 时，如果我们的协程超时，它会自动为我们请求取消。但在 `wait` 中并非如此；它的行为更接近我们之前在 `gather` 和 `as_completed` 中看到的。如果我们想因为超时而取消协程，我们必须显式地遍历任务并取消它们。

超时错误不会被抛出

与 `wait_for` 和 `as_completed` 不同，`wait` 在超时的情况下不依赖于异常。相反，如果发生超时，`wait` 将返回所有已完成的任务和超时发生时仍挂起的所有任务。

例如，让我们考察一个有两个请求很快完成，而另一个需要几秒钟的情况。我们将使用 `wait` 的 1 秒超时来理解当我们有超过超时时间的任务时会发生什么。对于 `return_when` 参数，我们将使用默认值 `ALL_COMPLETED`。

列表 4.15 使用 `wait` 设置超时

```
@async_timed()
async def main():
    async with aiohttp.ClientSession() as session:
        url = 'https:/ / example .com'
        fetchers = [asyncio.create_task(fetch_status(session, url),
                    asyncio.create_task(fetch_status(session, url),
                    asyncio.create_task(fetch_status(session, url, delay=3))]

        done, pending = await asyncio.wait(fetchers, timeout=1)

        print(f'Done task count: {len(done)}')
        print(f'Pending task count: {len(pending)}')
        for done_task in done:
            result = await done_task
            print(result)

asyncio.run(main())
```

运行前面的列表，我们的`wait`调用将在 1 秒后返回我们的`done`和`pending`集合。在`done`集合中，我们将看到我们的两个快速请求，因为它们在 1 秒内完成了。我们的慢速请求仍在运行，因此它在`pending`集合中。然后我们`await`完成的任务以提取它们的返回值。如果我们愿意，我们也可以取消`pending`任务。运行这段代码，我们将看到以下输出：

```
starting <function main at 0x11c68dd30> with args () {}
Done task count: 2
Pending task count: 1
200
200
finished <function main at 0x11c68dd30> in 1.0022 second(s)
```

注意，与之前一样，我们`pending`集合中的任务没有被取消，并且即使超时也会继续运行。如果我们有一个用例想要终止`pending`任务，我们需要显式地遍历`pending`集合并对每个任务调用`cancel`。

### 4.6.5 为什么要在任务中包装一切？

在本节的开始，我们提到将传递给`wait`的协程包装在任务中是最佳实践。为什么是这样？让我们回到我们之前的超时示例并稍作修改。假设我们有对两个不同 Web API 的请求，我们将它们称为 API A 和 API B。两者都可能很慢，但我们的应用程序可以在没有 API B 的结果的情况下运行，所以它只是一个“锦上添花”的功能。由于我们希望应用程序响应迅速，我们为请求完成设置了 1 秒的超时。如果 API B 的请求在超时后仍然挂起，我们将取消它并继续。让我们看看如果我们不将请求包装在任务中实现会发生什么。

列表 4.16 取消慢速请求

```
import asyncio
import aiohttp
from chapter_04 import fetch_status

async def main():
    async with aiohttp.ClientSession() as session:
        api_a = fetch_status(session, 'https:/ / www .example .com')
        api_b = fetch_status(session, 'https:/ / www .example .com', delay=2)

        done, pending = await asyncio.wait([api_a, api_b], timeout=1)

        for task in pending:
            if task is api_b:
                print('API B too slow, cancelling')
                task.cancel()

asyncio.run(main())
```

我们预计这段代码会打印出`API` `B` `is` `too` `slow` `and` `cancelling`，但如果我们根本看不到这条消息会怎样？这种情况可能发生，因为我们调用`wait`时只传递了协程，它们会被自动包装在任务中，返回的`done`和`pending`集合是`wait`为我们创建的任务。这意味着我们无法进行任何比较来查看`pending`集合中哪个特定的任务，例如`if` `task` `is` `api_b`，因为我们将会比较一个`task`对象，我们没有访问协程的能力。然而，如果我们把`fetch_status`包装在任务中，`wait`就不会创建任何新对象，并且`if` `task` `is` `api_b`的比较将像我们预期的那样工作。在这种情况下，我们正确地比较了两个`task`对象。

## 摘要

+   我们已经学会了如何使用和创建我们自己的异步上下文管理器。这些是特殊的类，允许我们异步获取资源然后释放它们，即使发生了异常。这些让我们可以以非冗余的方式清理我们可能获取的任何资源，并且当与 HTTP 会话以及数据库连接一起工作时也非常有用。我们可以使用特殊的`async` `with`语法来使用它们。

+   我们可以使用 aiohttp 库来执行异步网络请求。aiohttp 是一个使用非阻塞套接字的 Web 客户端和服务器。使用 Web 客户端，我们可以以不阻塞事件循环的方式并发执行多个网络请求。

+   `asyncio.gather`函数允许我们并发运行多个协程并等待它们完成。这个函数将在我们传递给它的所有 awaitables 都完成后返回。如果我们想要跟踪发生的任何错误，我们可以将`return_exceptions`设置为`True`。这将返回成功完成的 awaitables 的结果以及我们收到的任何异常。

+   我们可以使用`as_completed`函数来处理一组 awaitables 的结果，一旦它们完成。这将给我们一个 future 迭代器，我们可以遍历它。一旦协程或任务完成，我们就能访问结果并对其进行处理。

+   如果我们想要同时运行多个任务，但又想了解哪些任务已完成以及哪些仍在运行，我们可以使用`wait`函数。这个函数还允许我们在何时返回结果上拥有更大的控制权。当它返回时，我们将得到一组已完成的任务和一组仍在运行的任务。然后我们可以取消任何我们希望取消的任务，或者执行任何其他等待的操作。
