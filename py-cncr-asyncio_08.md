# 8 流

本章涵盖

+   传输和协议

+   使用流进行网络连接

+   异步处理命令行输入

+   使用流创建客户端/服务器应用程序

在编写网络应用程序时，例如在前几章中的回声客户端，我们已经使用了套接字库来读取和写入我们的客户端。虽然直接使用套接字在构建低级网络库时很有用，但它们最终是复杂的生物，其细微之处超出了本书的范围。话虽如此，许多套接字用例依赖于一些概念上简单的操作，例如启动服务器、等待客户端连接以及向客户端发送数据。asyncio 的设计者意识到了这一点，并构建了网络流 API 来为我们抽象掉套接字的细微之处。这些高级 API 比套接字更容易使用，使得任何客户端/服务器应用程序的构建都更加容易，并且比我们自己使用套接字更加健壮。在 asyncio 中，使用流是构建基于网络的应用程序的首选方式。

在本章中，我们首先将通过构建一个简单的 HTTP 客户端来学习使用低级传输和协议 API。了解这些 API 将为我们理解高级流 API 在后台如何工作打下基础。然后，我们将利用这些知识来学习流读取器和写入器，并使用它们构建一个非阻塞的命令行 SQL 客户端。此应用程序将异步处理用户输入，使我们能够从命令行并发运行多个查询。最后，我们将学习如何使用 asyncio 的服务器 API 来创建客户端和服务器应用程序，构建一个功能性的聊天服务器和聊天客户端。

## 8.1 流的介绍

在 asyncio 中，*流*是一组高级类和函数，用于创建和管理网络连接以及通用的数据流。使用它们，我们可以创建客户端连接以读取和写入服务器，甚至可以创建服务器并自行管理它们。这些 API 抽象了很多关于管理套接字的知识，例如处理 SSL 或丢失连接，使我们的开发生活变得稍微容易一些。

流 API 建立在称为*传输*和*协议*的低级 API 之上。这些 API 直接封装了我们之前使用的套接字（通常，任何通用的数据流），为我们提供了一个干净的 API 来读取和写入套接字数据。

这些 API 的结构与其他 API 略有不同，因为它们使用回调式设计。与之前我们像等待套接字数据那样主动等待不同，当我们实现的一个类上的方法被调用时，数据就可用。然后，我们根据需要处理在这个方法中接收到的数据。为了开始学习这些基于回调的 API 是如何工作的，让我们首先通过构建一个基本的 HTTP 客户端来了解如何使用低级传输和协议 API。

## 8.2 传输和协议

从高层次来看，传输是与任意数据流进行通信的抽象。当我们与套接字或任何数据流（如标准输入）通信时，我们使用一组熟悉的操作。我们从源读取数据或向源写入数据，当我们完成与它的交互后，我们关闭它。套接字完美地符合我们定义的这个传输抽象；也就是说，我们向它读取和写入数据，一旦完成，我们就关闭它。简而言之，传输为从源发送和接收数据提供了定义。根据我们使用的源类型，传输有几种实现方式。我们主要关注`ReadTransport`、`WriteTransport`和`Transport`，尽管还有其他用于处理 UDP 连接和子进程通信的传输。图 8.1 展示了传输的类层次结构。

![08-01](img/08-01.png)

图 8.1 传输的类层次结构

将数据从套接字发送和接收只是方程的一部分。那么套接字的生命周期又是怎样的呢？我们建立连接；写入数据然后处理我们收到的任何响应。这些都是协议所拥有的操作集。请注意，这里的协议仅仅是指一个 Python 类，而不是像 HTTP 或 FTP 这样的协议。传输管理数据传输，并在事件发生时调用协议上的方法，例如连接建立或数据准备好处理，如图 8.2 所示。

![08-02](img/08-02.png)

图 8.2 当事件发生时，传输在协议上调用方法。协议可以向传输写入数据。

为了理解传输和协议是如何协同工作的，我们将构建一个基本的应用程序来运行单个 HTTP GET 请求。我们首先需要做的是定义一个扩展`asyncio.Protocol`的类。我们将实现基类中的几个方法来发送请求、接收请求的数据以及处理连接中的任何错误。

我们需要实现的第一个协议方法是`connection_made`。当底层套接字成功连接到 HTTP 服务器时，传输会调用这个方法。这个方法使用`Transport`作为参数，我们可以用它来与服务器通信。在这种情况下，我们将使用传输立即发送 HTTP 请求。

我们需要实现的第二个方法是`data_received`。每当传输接收到数据时，它都会调用这个方法，并将数据作为字节传递给我们。这个方法可以被多次调用，因此我们需要创建一个内部缓冲区来存储数据。

现在的问题变成了，我们如何知道我们的响应已经完成？为了回答这个问题，我们将实现一个名为 `eof_received` 的方法。当接收到 *文件结束符* 时，这个方法会被调用，对于套接字来说，这发生在服务器关闭连接的时候。一旦这个方法被调用，我们就可以保证 `data_received` 将不会被再次调用。`eof_received` 方法返回一个 `Boolean` 值，用于确定如何关闭传输（在这个例子中是关闭客户端套接字）。返回 `False` 确保传输会自行关闭，而返回 `True` 则意味着我们编写的协议实现将关闭连接。在这种情况下，由于我们不需要在关闭时执行任何特殊逻辑，我们的方法应该返回 `False`，因此我们不需要自己处理关闭传输。

根据我们描述的，我们只有一种方法可以将东西存储在内部缓冲区中。那么，我们的协议的消费者如何在请求完成后获取结果呢？为了做到这一点，我们可以在内部创建一个 `Future` 来保存完成时的结果。然后，在 `eof_received` 方法中，我们将 `future` 的结果设置为 HTTP 响应的结果。然后，我们将定义一个名为 `get_response` 的协程，它将等待这个 `future`。

让我们将上面描述的内容实现为我们自己的协议。我们将称之为 `HTTPGetClientProtocol`。

列表 8.1 使用传输和协议运行 HTTP 请求

```
import asyncio
from asyncio import Transport, Future, AbstractEventLoop
from typing import Optional

class HTTPGetClientProtocol(asyncio.Protocol):

    def __init__(self, host: str, loop: AbstractEventLoop):
        self._host: str = host
        self._future: Future = loop.create_future()
        self._transport: Optional[Transport] = None
        self._response_buffer: bytes = b''

    async def get_response(self):                                  ❶
        return await self._future

    def _get_request_bytes(self) -> bytes:                         ❷
        request = f"GET / HTTP/1.1\r\n" \
                  f"Connection: close\r\n" \
                  f"Host: {self._host}\r\n\r\n"
        return request.encode()

    def connection_made(self, transport: Transport):
        print(f'Connection made to {self._host}')
        self._transport = transport
        self._transport.write(self._get_request_bytes())           ❸

    def data_received(self, data):
        print(f'Data received!')
        self._response_buffer = self._response_buffer + data       ❹

    def eof_received(self) -> Optional[bool]:
        self._future.set_result(self._response_buffer.decode())    ❺
        return False

    def connection_lost(self, exc: Optional[Exception]) -> None:   ❻
        if exc is None:
            print('Connection closed without error.')
        else:
            self._future.set_exception(exc)
```

❶ 等待内部 `future` 直到从服务器收到响应。

❷ 创建 HTTP 请求。

❸ 一旦建立了连接，使用传输发送请求。

❹ 一旦我们有数据，将其保存到我们的内部缓冲区。

❺ 一旦连接关闭，使用缓冲区完成 `future`。

❻ 如果连接在没有错误的情况下关闭，则不执行任何操作；否则，使用异常完成 `future`。

现在我们已经实现了我们的协议，让我们用它来发送一个真实的请求。为此，我们需要在 asyncio 事件循环中学习一个新的协程方法，名为 `create_connection`。此方法将创建一个到指定主机的套接字连接，并将其包装在一个适当的传输中。除了主机和端口外，它还接受一个 *协议工厂*。协议工厂是一个创建协议实例的函数；在我们的例子中，是我们刚刚创建的 `HTTPGetClientProtocol` 类的实例。当我们调用这个协程时，我们得到了协程创建的传输以及工厂创建的协议实例。

列表 8.2 使用协议

```
import asyncio
from asyncio import AbstractEventLoop
from chapter_08.listing_8_1 import HTTPGetClientProtocol

async def make_request(host: str, port: int, loop: AbstractEventLoop) -> str:
    def protocol_factory():
        return HTTPGetClientProtocol(host, loop)

    _, protocol = await loop.create_connection(protocol_factory, host=host, port=port)

    return await protocol.get_response()

async def main():
    loop = asyncio.get_running_loop()
    result = await make_request('www .example .com', 80, loop)
    print(result)

asyncio.run(main())
```

我们首先定义了一个`make_request`方法，该方法接受我们想要请求的主机和端口，以及服务器的响应。在这个方法内部，我们为我们的协议工厂创建了一个内部方法，用于创建一个新的`HTTPGetClientProtocol`。然后，我们使用主机和端口调用`create_connection`，它返回我们的工厂创建的传输和协议。我们不需要传输，所以我们忽略它，但我们需要协议，因为我们想使用`get_response`协程；因此，我们将它在`protocol`变量中跟踪。最后，我们等待协议的`get_response`协程，该协程将等待 HTTP 服务器响应结果。在我们的主协程中，我们等待`make_request`并打印响应。执行此操作后，你应该看到如下 HTTP 响应（为了简洁，我们省略了 HTML 正文）：

```
Connection made to www .example .com
Data received!
HTTP/1.1 200 OK
Age: 193241
Cache-Control: max-age=604800
Content-Type: text/html; charset=UTF-8
Connection closed without error.
```

我们已经学会了使用传输和协议。这些 API 是低级别的，因此不是在 asyncio 中处理流的推荐方式。让我们看看如何使用*流*，这是一个高级抽象，它扩展了传输和协议。

## 8.3 流读取器和流写入器

传输和协议是低级别的 API，最适合我们需要直接控制发送和接收数据时的情况。例如，如果我们正在设计一个网络库或 Web 框架，我们可能会考虑使用传输和协议。对于大多数应用程序，我们不需要这种级别的控制，使用传输和协议将涉及我们编写大量重复的代码。

asyncio 的设计者意识到了这一点，并创建了高级的*流*API。这个 API 将传输和协议的标准用例封装到两个易于理解和使用的类中：`StreamReader`和`StreamWriter`。正如你所猜到的，它们分别处理从流中读取和写入。使用这些类是推荐在 asyncio 中开发网络应用程序的方式。

为了理解如何使用这些 API，让我们以我们的 HTTP GET 请求示例为例，并将其转换为流。我们不是直接实例化`StreamReader`和`StreamWriter`实例，asyncio 提供了一个名为`open_connection`的库协程函数，它将为我们创建它们。这个协程接受我们将要连接的主机和端口，并返回一个包含`StreamReader`和`StreamWriter`的元组。我们的计划是使用`StreamWriter`发送 HTTP 请求，使用`StreamReader`读取响应。`StreamReader`的方法易于理解，我们有一个方便的`readline`协程，它等待我们有一行数据。或者，我们也可以使用`StreamReader`的`read`协程，它等待指定数量的字节到达。

`StreamWriter` 稍微复杂一些。它有一个我们预期的 `write` 方法，但它是一个普通方法，*而不是* 协程。内部，流写入器会立即尝试写入套接字的输出缓冲区，但这个缓冲区可能已满。如果套接字的写入缓冲区已满，数据将存储在内部队列中，稍后可以进入缓冲区。这可能导致潜在的问题，因为调用 `write` 并不一定立即发送数据。这可能会导致潜在的内存问题。想象一下，我们的网络连接变得缓慢，每秒只能发送 1 KB，但我们的应用程序每秒写入 1 MB。在这种情况下，我们的应用程序的写入缓冲区将比我们发送数据到套接字缓冲区的速度更快地填满，最终我们将开始达到机器的内存限制，从而引发崩溃。

我们如何等待所有数据都正确发送出去？为了解决这个问题，我们有一个名为 `drain` 的协程方法。这个协程将阻塞，直到所有排队的数据都发送到套接字，确保我们在继续之前已经写完了所有内容。我们希望在调用 `write` 之后使用函数的模式，我们总是会 `await` 一个对 `drain` 的调用。技术上讲，在每次 `write` 之后调用 `drain` 不是必需的，但这是一个好主意，可以帮助防止错误。

列表 8.3 使用流读取器和写入器的 HTTP 请求

```
import asyncio
from asyncio import StreamReader
from typing import AsyncGenerator

async def read_until_empty(stream_reader: StreamReader) -> AsyncGenerator[str, None]:
    while response := await stream_reader.readline():                                                  ❶
        yield response.decode()

async def main():
    host: str = 'www .example .com'
    request: str = f"GET / HTTP/1.1\r\n" \
                   f"Connection: close\r\n" \
                   f"Host: {host}\r\n\r\n"

    stream_reader, stream_writer = await asyncio.open_connection('www .example .com', 80)

    try:
        stream_writer.write(request.encode())                                                          ❷
        await stream_writer.drain()

        responses = [response async for response in read_until_empty(stream_reader)]                   ❸

        print(''.join(responses))
    finally:
        stream_writer.close()                                                                          ❹
        await stream_writer.wait_closed()

asyncio.run(main())
```

❶ 读取一行并解码，直到没有剩余的行。

❷ 写入 HTTP 请求，并排空写入器。

❸ 读取每一行，并将其存储在列表中。

❹ 关闭写入器，并等待其完成关闭。

在前面的列表中，我们首先创建了一个便利的异步生成器，用于从 `StreamReader` 读取所有行，将它们解码成字符串，直到没有剩余的行需要处理。然后，在我们的主协程中，我们打开到 example.com 的连接，在这个过程中创建了一个 `StreamReader` 和 `StreamWriter` 实例。然后我们写入请求并排空流写入器，分别使用 `write` 和 `drain`。一旦我们写完了请求，我们使用我们的异步生成器从响应中获取每一行，并将它们存储在 `responses` 列表中。最后，我们通过调用 `close` 关闭 `StreamWriter` 实例，然后等待 `wait_closed` 协程。为什么在这里需要调用一个方法和一个协程？原因是当我们调用 `close` 时，会发生一些事情，比如注销套接字和调用底层传输的 `connection_lost` 方法。这些都是在事件循环的后续迭代中异步发生的，这意味着在我们调用 `close` 之后，我们的连接不会立即关闭，而是在稍后某个时间。如果你需要在继续之前等待连接关闭，或者担心在关闭过程中可能发生的任何异常，调用 `wait_closed` 是最佳实践。

通过进行网络请求，我们已经学会了关于流 API 的基础知识。这些类的作用不仅限于基于 Web 和网络的应用程序。接下来，我们将看到如何利用流读取器创建非阻塞的命令行应用程序。

## 8.4 非阻塞命令行输入

在 Python 中，当我们需要获取用户输入时，我们通常使用`input`函数。这个函数会停止执行流程，直到用户提供了输入并按下 Enter 键。如果我们想在后台运行代码的同时保持对输入的响应呢？例如，我们可能希望让用户能够并发启动多个长时间运行的任务，比如长时间运行的 SQL 查询。在命令行聊天应用程序的情况下，我们可能希望用户能够在接收其他用户的消息的同时输入一条消息。

由于 asyncio 是单线程的，在 asyncio 应用程序中使用`input`意味着我们停止事件循环运行，直到用户提供输入，这会停止我们整个应用程序。即使使用任务在后台启动操作也不会起作用。为了演示这一点，让我们尝试创建一个应用程序，用户可以输入应用程序睡眠的时间。我们希望能够在接受用户输入的同时并发运行多个睡眠操作，所以我们将要求用户输入睡眠的秒数并在循环中创建一个`delay`任务。

列表 8.4 尝试后台任务

```
import asyncio
from util import delay

async def main():
    while True:
        delay_time = input('Enter a time to sleep:')
        asyncio.create_task(delay(int(delay_time)))

asyncio.run(main())
```

如果这段代码按我们的预期工作，在我们输入一个数字后，我们预计会看到`sleeping` `for` `n` `second(s)`打印出来，然后`finished` `sleeping` `for` `n` `second(s)` *n* 秒后。然而，情况并非如此，我们什么也没有看到，除了提示我们输入睡眠时间的提示符。这是因为我们的代码中没有`await`，因此任务从未有机会在事件循环上运行。我们可以通过在`create_task`行之后放置`await` `asyncio.sleep(0)`来解决这个问题，这将安排任务（这被称为“让出事件循环”，将在第十四章中介绍）。即使有了这个技巧，因为它停止了整个线程，`input`调用仍然会阻止我们创建的任何后台任务运行到完成。

我们真正想要的是让`input`函数成为一个协程，这样我们就可以编写类似`delay_time` `=` `await` `input('Enter` `a` `time` `to` `sleep:').`的东西。如果我们能这样做，我们的任务就会正确地安排，并在我们等待用户输入时继续运行。不幸的是，没有`input`的协程版本，所以我们需要做些其他的事情。

这就是协议和流读取器能帮我们解决问题的地方。回想一下，流读取器有一个`readline`协程，这正是我们正在寻找的协程类型。如果我们能将流读取器连接到标准输入，我们就可以使用这个协程来处理用户输入。

asyncio 在事件循环上有一个名为`connect_read_pipe`的协程方法，它将一个协议连接到一个文件对象，这几乎是我们想要的。这个协程方法接受一个*协议工厂*和一个*管道*。协议工厂只是一个创建协议实例的函数。管道是一个文件对象，它被定义为具有`read`和`write`等方法的对象。然后`connect_read_pipe`协程将管道连接到工厂创建的协议，从管道获取数据并将其发送到协议。

在标准控制台输入方面，`sys.stdin`符合我们可以传递给`connect_read_pipe`的文件对象。一旦我们调用这个协程，我们将得到一个元组，包含我们的工厂函数创建的协议和一个`ReadTransport`。现在的问题是，我们应该在工厂中创建什么协议，以及我们如何将这个协议与具有我们想要使用的`readline`协程的`StreamReader`连接起来？

asyncio 提供了一个名为`StreamReaderProtocol`的实用类，用于将流读取器的实例连接到协议。当我们实例化这个类时，我们传递一个流读取器的实例。然后协议类将委托给我们所创建的流读取器，允许我们使用流读取器从标准输入读取数据。将这些部件组合在一起，我们可以创建一个在等待用户输入时不会阻塞事件循环的命令行应用程序。

对于 Windows 用户

不幸的是，在 Windows 上`connect_read_pipe`将无法与`sys.stdin`一起工作。这是由于 Windows 实现文件描述符的方式导致的未修复的 bug。为了在 Windows 上工作，您需要在一个单独的线程中调用`sys.stdin.readline()`，使用我们在第七章中探索的技术。您可以在[`bugs.python.org/issue26832`](https://bugs.python.org/issue26832)了解更多关于此问题的信息。

由于我们将在本章的其余部分重复使用异步标准输入读取器，让我们将其创建在自己的文件`listing_8_5.py`中。然后我们将在本章的其余部分导入它。

列表 8.5 异步标准输入读取器

```
import asyncio
from asyncio import StreamReader
import sys

async def create_stdin_reader() -> StreamReader:
    stream_reader = asyncio.StreamReader()
    protocol = asyncio.StreamReaderProtocol(stream_reader)
    loop = asyncio.get_running_loop()
    await loop.connect_read_pipe(lambda: protocol, sys.stdin)
    return stream_reader
```

在前面的列表中，我们创建了一个可重用的协程`create_stdin_reader`，它创建一个`StreamReader`，我们将使用它来异步读取标准输入。我们首先创建一个流读取器实例，并将其传递给一个流读取器协议。然后我们调用`connect_read_pipe`，传入一个作为 lambda 函数的协议工厂。这个 lambda 函数返回我们之前创建的流读取器协议。我们还传递`sys.stdin`来将标准输入连接到我们的流读取器协议。由于我们不需要它们，我们忽略了`connect_read_pipe`返回的传输和协议。现在我们可以使用这个函数来异步地从标准输入读取并构建我们的应用程序。

列表 8.6 使用流读取器进行输入

```
import asyncio
from chapter_08.listing_8_5 import create_stdin_reader
from util import delay

async def main():
    stdin_reader = await create_stdin_reader()
    while True:
        delay_time = await stdin_reader.readline()
        asyncio.create_task(delay(int(delay_time)))

asyncio.run(main())
```

在我们的主协程中，我们调用 `create_stdin_reader` 并无限循环，等待用户通过 `readline` 协程输入。一旦用户在键盘上按下 Enter 键，这个协程将传递输入的文本。一旦我们收到用户的输入，我们将它转换为一个整数（注意在这里，对于实际的应用程序，我们应该添加代码来处理不良输入，因为我们现在传递一个字符串会导致崩溃）并创建一个 `delay` 任务。运行这个任务，你将能够同时运行多个 `delay` 任务，同时还能输入命令行输入。例如，分别输入 5 秒、4 秒和 3 秒的延迟，你应该看到以下输出：

```
5
sleeping for 5 second(s)
4
sleeping for 4 second(s)
3
sleeping for 3 second(s)
finished sleeping for 5 second(s)
finished sleeping for 4 second(s)
finished sleeping for 3 second(s)
```

这可行，但这种方法有一个关键的缺陷。如果我们输入输入延迟时间时控制台上出现消息，会发生什么？为了测试这个问题，我们将输入一个 3 秒的延迟时间，然后开始快速按下 1。这样做，我们会看到以下类似的情况：

```
3
sleeping for 3 second(s)
111111finished sleeping for 3 second(s)
11
```

当我们输入时，来自我们的延迟任务的消息打印出来，打断了我们的输入行，并迫使它继续在下一行。此外，输入缓冲区现在只有 `11`，这意味着如果我们按下 Enter，我们将创建一个持续该时间的 `delay` 任务，丢失了前几部分输入。这是因为默认情况下，终端以 *cooked* 模式运行。在这种模式下，终端将用户输入回显到标准输出，并处理特殊键，如 Enter 和 CTRL-C。这个问题出现是因为 `delay` 协程在终端回显输出时写入标准输出，导致竞争条件。

屏幕上还有一个位置，标准输出会写入。这被称为 *光标*，它就像在文字处理程序中看到的光标一样。当我们输入时，光标停留在我们的键盘输入打印出的行上。这意味着任何来自其他协程的输出消息都会打印在我们的输入所在的同一行，因为这是光标所在的位置，导致奇怪的行为。

为了解决这些问题，我们需要两种解决方案的组合。第一个是将终端的输入回显引入我们的 Python 应用程序。这将确保，当我们回显用户输入时，我们不会在单线程的情况下写入来自其他协程的任何输出消息。第二个是在我们写入输出消息时移动屏幕上的光标，确保我们不将输出消息写入我们的输入所在的同一行。我们可以通过操作终端设置和使用转义序列来实现这些操作。

### 8.4.1 终端 raw 模式和 read 协程

由于我们的终端以 cooked 模式运行，它会在我们的应用程序外部为我们处理 `readline` 上的用户输入。我们如何将这种处理引入我们的应用程序，以便我们避免之前看到的竞争条件？

答案是将终端切换到**raw**模式。在 raw 模式下，终端不再为我们进行缓冲、预处理和回显，每个按键都会发送到应用程序。然后，就由我们来决定如何回显和预处理。虽然这意味着我们必须做额外的工作，但它也意味着我们可以在写入标准输出方面拥有更精细的控制，从而给我们提供避免竞争条件所需的权力。

Python 允许我们更改终端到 raw 模式，但也允许`cbreak`模式。这种模式的行为类似于 raw 模式，不同之处在于像 CTRL-C 这样的按键仍然会被为我们解释，从而节省我们一些工作。我们可以通过使用`tty`模块和`setcbreak`函数来进入 raw 模式，如下所示：

```
import tty
import sys
tty.setcbreak(sys.stdin)
```

一旦我们进入`cbreak`模式，我们就需要重新思考我们的应用程序设计。`readline`协程将不再工作，因为在 raw 模式下，它不会为我们回显任何输入。相反，我们希望一次读取一个字符并将其存储在我们的内部缓冲区中，回显每个输入的字符。我们创建的标准输入流读取器有一个名为`read`的方法，该方法接受从流中读取的字节数。调用`read(1)`将一次读取一个字符，然后我们可以将其存储在缓冲区中并回显到标准输出。

现在我们有两块拼图要解决这个难题，进入`cbreak`模式和一次读取一个输入字符，将其回显到标准输出。我们需要思考如何显示`delay`协程的输出，以确保它不会干扰我们的输入。

让我们定义一些要求，使我们的应用程序更加用户友好，并解决输出写入与输入同一行的问题。然后，我们将让这些要求指导我们的实现：

1.  用户输入字段应始终保持在屏幕底部。

1.  协程输出应从屏幕顶部开始并向下移动。

1.  当屏幕上的消息行数超过可用行数时，现有消息应向上滚动。

给定这些要求，我们如何显示`delay`协程的输出？鉴于我们希望在消息行数超过可用行数时向上滚动消息，直接使用 print 将标准输出会变得很棘手。为此，我们将采取的方法是保持一个要写入标准输出的消息的*deque*（双端队列）。我们将设置 deque 中元素的最大数量为终端屏幕上的行数。当 deque 满时，这将给我们想要的滚动行为，因为 deque 后面的项目将被丢弃。当新的消息被追加到 deque 中时，我们将移动到屏幕顶部并重新绘制每个消息。这将使我们得到所需的滚动行为，而无需保留太多关于标准输出状态的信息。这使得我们的应用程序流程看起来像图 8.3 中的插图。

![08-03](img/08-03.png)

图 8.3 延迟控制台应用程序

我们对该应用程序的计划如下：

1.  将光标移动到屏幕底部，当按下键时，将其追加到我们的内部缓冲区，并将按键回显到标准输出。

1.  当用户按下 Enter 键时，创建一个`delay`任务。我们不会将输出消息写入标准输出，而是将它们追加到一个双端队列中，其元素的最大数量等于控制台上的行数。

1.  一旦消息进入双端队列，我们将在屏幕上重新绘制输出。我们首先将光标移动到屏幕的左上角。然后，我们将打印出双端队列中的所有消息。完成后，我们将光标返回到之前的输入行和列。

要以这种方式实现应用程序，我们首先需要学习如何移动光标在屏幕上。我们可以使用 ANSI *转义码*来完成这项任务。这些是我们可以写入标准输出的特殊代码，可以执行诸如更改文本颜色、移动光标上下和删除行等操作。转义序列首先由一个转义码引入；在 Python 中，我们可以通过向控制台打印`\033`来实现。我们将需要使用的大多数转义序列都是由*控制序列引入符*引入的，它以打印`\033[`开始。为了更好地理解这一点，让我们看看如何将光标移动到当前光标下方五行的位置。

```
        sys.stdout.write('\033[5E')
```

这个转义序列以控制序列引入符开头，后跟`5E`。5 代表从当前光标行开始我们希望下移的行数，而 E 是“向下移动这么多行”的代码。转义序列简洁且稍难理解。在下一个列表中，我们将创建几个具有清晰名称的函数来解释每个转义码的作用，并在未来的列表中导入它们。如果您想了解更多关于 ANSI 转义序列及其工作原理的解释，Wikipedia 上关于该主题的文章提供了很好的信息，链接为[`en.wikipedia.org/wiki/ANSI_escape_code`](https://en.wikipedia.org/wiki/ANSI_escape_code)。

让我们思考一下我们需要如何移动光标来屏幕周围，以确定我们需要实现哪些函数。首先，我们需要将光标移动到屏幕底部以接受用户输入。然后，一旦用户按下 Enter 键，我们需要清除他们输入的任何文本。为了从屏幕顶部打印协程输出消息，我们需要能够移动到屏幕的第一行。我们还需要保存和恢复光标当前的位置，因为在从协程中输入消息时，它可能会打印一条消息，这意味着我们需要将其移回正确的位置。我们可以使用以下转义码函数来完成这些操作：

列表 8.7 转义序列便利函数

```
import sys
import shutil

def save_cursor_position():
    sys.stdout.write('\0337')

def restore_cursor_position():
    sys.stdout.write('\0338')

def move_to_top_of_screen():
    sys.stdout.write('\033[H')

def delete_line():
    sys.stdout.write('\033[2K')

def clear_line():
    sys.stdout.write('\033[2K\033[0G')

def move_back_one_char():
    sys.stdout.write('\033[1D')

def move_to_bottom_of_screen() -> int:
    _, total_rows = shutil.get_terminal_size()
    input_row = total_rows - 1
    sys.stdout.write(f'\033[{input_row}E')
    return total_rows
```

现在我们有一组可重用的函数来在屏幕上移动光标，让我们实现一个可重用的协程，用于逐个读取标准输入。我们将使用 `read` 协程来完成此操作。一旦我们读取了一个字符，我们将将其写入标准输出，并将字符存储在内部缓冲区中。由于我们还想处理用户按下 Delete 的情况，我们将监视 Delete 键。当用户按下它时，我们将从缓冲区和标准输出中删除字符。

列表 8.8 逐个读取输入

```
import sys
from asyncio import StreamReader
from collections import deque
from chapter_08.listing_8_7 import move_back_one_char, clear_line

async def read_line(stdin_reader: StreamReader) -> str:
    def erase_last_char():                                     ❶
        move_back_one_char()
        sys.stdout.write(' ')
        move_back_one_char()

    delete_char = b'\x7f'
    input_buffer = deque()
    while (input_char := await stdin_reader.read(1)) != b'\n':
        if input_char == delete_char:                          ❷
            if len(input_buffer) > 0:
                input_buffer.pop()
                erase_last_char()
                sys.stdout.flush()
        else:
            input_buffer.append(input_char)                    ❸
            sys.stdout.write(input_char.decode())
            sys.stdout.flush()
    clear_line()
    return b''.join(input_buffer).decode()
```

❶ 删除标准输出中前一个字符的便利函数

❷ 如果输入字符是退格键，则删除最后一个字符。

❸ 如果输入字符不是退格键，将其追加到缓冲区并回显。

我们的协程接收一个流读取器，该读取器已连接到标准输入。然后我们定义一个便利函数来擦除标准输出的前一个字符，因为我们将在用户按下 Delete 键时需要这个功能。然后我们进入一个 `while` 循环，逐个读取字符，直到用户按下 Enter。如果用户按下 Delete，我们将从缓冲区和标准输出中删除最后一个字符。否则，我们将它追加到缓冲区并回显。一旦用户按下 Enter，我们将清除输入行并返回缓冲区的内容。

接下来，我们需要定义一个队列，我们将存储想要打印到标准输出的消息。由于我们希望在追加消息时重新绘制输出，我们将定义一个类，该类封装一个双端队列并接受一个可等待的回调。我们传递的回调将负责重新绘制输出。我们还将为我们的类添加一个 `append` 协程方法，该方法将项目追加到双端队列并使用当前双端队列中的项目集调用回调。

列表 8.9 消息存储

```
from collections import deque
from typing import Callable, Deque, Awaitable

class MessageStore:
    def __init__(self, callback: Callable[[Deque], Awaitable[None]], max_size: int):
        self._deque = deque(maxlen=max_size)
        self._callback = callback

    async def append(self, item):
        self._deque.append(item)
        await self._callback(self._deque)
```

现在，我们有了创建应用程序的所有部件。我们将重写我们的 `delay` 协程，以便向消息存储中添加消息。然后，在我们的主协程中，我们将创建一个辅助协程来重新绘制双端队列中的消息到标准输出。这是我们传递给 `MessageStore` 的回调。然后，我们将使用我们之前实现的 `read_line` 协程来接受用户输入，当用户按下 Enter 时创建一个延迟任务。

列表 8.10 异步延迟应用程序

```
import asyncio
import os
import tty
from collections import deque
from chapter_08.listing_8_5 import create_stdin_reader
from chapter_08.listing_8_7 import *
from chapter_08.listing_8_8 import read_line
from chapter_08.listing_8_9 import MessageStore

async def sleep(delay: int, message_store: MessageStore):
    await message_store.append(f'Starting delay {delay}')    ❶
    await asyncio.sleep(delay)
    await message_store.append(f'Finished delay {delay}')

async def main():
    tty.setcbreak(sys.stdin)
    os.system('clear')
    rows = move_to_bottom_of_screen()

    async def redraw_output(items: deque):                   ❷
        save_cursor_position()
        move_to_top_of_screen()
        for item in items:
            delete_line()
            print(item)
        restore_cursor_position()

    messages = MessageStore(redraw_output, rows - 1)

    stdin_reader = await create_stdin_reader()

    while True:
        line = await read_line(stdin_reader)
        delay_time = int(line)
        asyncio.create_task(sleep(delay_time, messages))

asyncio.run(main())
```

❶ 将输出消息追加到消息存储中。

❷ 回调用于将光标移动到屏幕顶部；重新绘制输出并将光标移回。

运行此程序，您将能够创建延迟并观察输入写入控制台，即使您在输入时也是如此。虽然它比我们的第一次尝试更复杂，但我们已经构建了一个避免我们之前在写入标准输出时遇到的问题的应用程序。

我们构建的适用于 `delay` 协程，但对于更实际的应用又如何呢？我们刚刚定义的组件足够健壮，我们可以通过重用它们来创建更有用的应用程序。例如，让我们思考一下如何创建一个命令行 SQL 客户端。某些查询可能需要很长时间才能执行，但在此期间我们可能想运行其他查询或取消正在运行的查询。使用我们刚刚构建的组件，我们可以创建这种类型的客户端。让我们使用第五章中创建的之前的电子商务产品数据库来构建一个，其中我们创建了一个包含一系列服装品牌、产品和 SKU 的模式。我们将创建一个连接池来连接到我们的数据库，并重用之前示例中的代码来接受和运行查询。我们将输出查询的基本信息到控制台——目前，只是返回的行数。

列表 8.11 一个异步命令行 SQL 客户端

```
import asyncio
import asyncpg
import os
import tty
from collections import deque
from asyncpg.pool import Pool
from chapter_08.listing_8_5 import create_stdin_reader
from chapter_08.listing_8_7 import *
from chapter_08.listing_8_8 import read_line
from chapter_08.listing_8_9 import MessageStore

async def run_query(query: str, pool: Pool, message_store: MessageStore):
    async with pool.acquire() as connection:
        try:
            result = await connection.fetchrow(query)
            await message_store.append(f'Fetched {len(result)} rows from: {query}')
        except Exception as e:
            await message_store.append(f'Got exception {e} from: {query}')

async def main():
    tty.setcbreak(0)
    os.system('clear')
    rows = move_to_bottom_of_screen()

    async def redraw_output(items: deque):
        save_cursor_position()
        move_to_top_of_screen()
        for item in items:
            delete_line()
            print(item)
        restore_cursor_position()

    messages = MessageStore(redraw_output, rows - 1)

    stdin_reader = await create_stdin_reader()

    async with asyncpg.create_pool(host='127.0.0.1',
                                   port=5432,
                                   user='postgres',
                                   password='password',
                                   database='products',
                                   min_size=6,
                                   max_size=6) as pool:

        while True:
            query = await read_line(stdin_reader)
            asyncio.create_task(run_query(query, pool, messages))

asyncio.run(main())
```

我们的代码几乎和之前一样，区别在于我们不是创建一个 `delay` 协程，而是创建一个 `run_query` 协程。它不是简单地等待任意时间，而是运行用户输入的查询，这可能需要任意时间。这使得我们可以在其他查询仍在运行时从命令行发出新的查询；它还允许我们在输入新查询的同时看到已完成查询的输出。

我们现在知道如何创建在执行其他代码并写入控制台的同时可以处理输入的命令行客户端。接下来，我们将学习如何使用更高层次的 asyncio API 创建服务器。

## 8.5 创建服务器

当我们构建服务器，例如我们的回声服务器时，我们已经创建了一个服务器套接字，将其绑定到一个端口并等待传入的连接。虽然这可行，但 asyncio 允许我们以更高层次的抽象创建服务器，这意味着我们可以创建服务器而无需担心管理套接字。以这种方式创建服务器简化了我们需要编写的套接字代码，因此，使用这些高级 API 是推荐的方式来创建和管理使用 asyncio 的服务器。

我们可以使用 `asyncio.start_server` 协程来创建一个服务器。这个协程接受几个可选参数来配置诸如 SSL 之类的设置，但我们最感兴趣的参数是 `host`、`port` 和 `client_connected_cb`。主机和端口就像我们之前看到的：服务器套接字将监听连接的地址。更有趣的部分是 `client_connected_cb`，它是一个回调函数或协程，每当客户端连接到服务器时都会运行。这个回调函数接受一个 `StreamReader` 和 `StreamWriter` 作为参数，这将使我们能够从连接到服务器的客户端读取和写入。

当我们等待 `start_server` 时，它将返回一个 `AbstractServer` 对象。除了 `serve_forever` 方法外，这个类缺少许多我们需要的有趣方法，`serve_forever` 方法将服务器无限期运行，直到我们终止它。这个类也是一个异步上下文管理器。这意味着我们可以使用它的一个实例与 `async` `with` 语法一起使用，以便在退出时正确关闭服务器。

为了掌握创建服务器的技巧，让我们再次创建一个回声服务器，但让它更高级一些。我们不仅会回显输出，还会显示有关连接了多少其他客户端的信息。当客户端从服务器断开连接时，我们也会显示信息。为了管理这些，我们将创建一个名为 `ServerState` 的类来管理连接的用户数量。一旦用户连接，我们将他们添加到服务器状态，并通知其他客户端他们已连接。

列表 8.12 使用服务器对象创建回声服务器

```
import asyncio
import logging
from asyncio import StreamReader, StreamWriter

class ServerState:

    def __init__(self):
        self._writers = []

    async def add_client(self, reader: StreamReader, writer: StreamWriter):  ❶
        self._writers.append(writer)
        await self._on_connect(writer)
        asyncio.create_task(self._echo(reader, writer))

    async def _on_connect(self, writer: StreamWriter):                       ❷
        writer.write(f'Welcome! {len(self._writers)} user(s) are online!\n'.encode())
        await writer.drain()
        await self._notify_all('New user connected!\n')

    async def _echo(self, reader: StreamReader, writer: StreamWriter):       ❸
        try:
            while (data := await reader.readline()) != b'':
                writer.write(data)
                await writer.drain()
            self._writers.remove(writer)
            await self._notify_all(f'Client disconnected. {len(self._writers)} user(s) are online!\n')
        except Exception as e:
            logging.exception('Error reading from client.', exc_info=e)
            self._writers.remove(writer)

    async def _notify_all(self, message: str):                               ❹
        for writer in self._writers:
            try:
                writer.write(message.encode())
                await writer.drain()
            except ConnectionError as e:
                logging.exception('Could not write to client.', exc_info=e)
                self._writers.remove(writer)

async def main():
    server_state = ServerState()

    async def client_connected(reader: StreamReader, writer:                 ❺
     StreamWriter) -> None:                                 
        await server_state.add_client(reader, writer)

    server = await asyncio.start_server(client_connected, '127.0.0.1', 8000) ❻

    async with server:
        await server.serve_forever()

asyncio.run(main())
```

❶ 将客户端添加到服务器状态，并创建一个回声任务。

❷ 在新的连接上，告诉客户端有多少用户在线，并通知其他新用户。

❸ 当客户端断开连接时，处理回声用户输入，并通知其他用户断开连接。

❹ 辅助方法，用于向所有其他用户发送消息。如果消息发送失败，则移除该用户。

❺ 当客户端连接时，将该客户端添加到服务器状态。

❻ 启动服务器，并永久提供服务。

当用户连接到我们的服务器时，我们的 `client_connected` 回调会返回该用户的读取器和写入器，这反过来又调用服务器状态的 `add_client` 协程。在 `add_client` 协程中，我们存储 `StreamWriter`，这样我们就可以向所有已连接客户端发送消息，并在客户端断开连接时移除它。然后我们调用 `_on_connect`，向客户端发送一条消息，告知他们有多少其他用户已连接。在 `_on_connect` 中，我们还通知任何其他已连接客户端有新用户已连接。

`_echo` 协程类似于我们过去所做，但有一个转折，即当用户断开连接时，我们通知任何其他已连接客户端有人断开连接。在运行此操作时，你应该有一个功能正常的回声服务器，让每个客户端都知道何时有新用户连接到或从服务器断开连接。

我们已经看到了如何创建一个比之前更高级的 asyncio 服务器。接下来，让我们在此基础上构建，创建一个聊天服务器和聊天客户端——这将是更高级的内容。

## 8.6 创建聊天服务器和客户端

我们现在知道如何创建服务器并处理异步命令行输入。我们可以将这两个领域的知识结合起来，创建两个应用程序。第一个是一个聊天服务器，可以同时接受多个聊天客户端，第二个是一个连接到服务器并发送接收聊天消息的聊天客户端。

在我们开始设计应用程序之前，让我们先从一些将帮助我们做出正确设计选择的需求开始。首先，对于我们的服务器：

1.  一个聊天客户端应该能够在提供用户名时连接到服务器。

1.  一旦用户连接上了，他们应该能够向服务器发送聊天消息，并且每条消息都应该发送给服务器上所有连接的用户。

1.  为了防止空闲用户占用资源，如果一个用户空闲超过一分钟，服务器应该断开他们的连接。

第二，对于我们的客户端：

1.  当用户启动应用程序时，客户端应该提示输入用户名并尝试连接到服务器。

1.  一旦连接，用户将看到来自其他客户端的消息从屏幕顶部滚动下来。

1.  用户应该在屏幕底部有一个输入字段。当用户按下 Enter 键时，输入框中的文本应该发送到服务器，然后发送给所有其他已连接的客户端。

给定这些需求，让我们首先思考一下客户端和服务器之间的通信应该是什么样的。首先，我们需要从客户端向服务器发送一条包含我们用户名的消息。我们需要区分使用用户名连接和发送消息，因此我们将引入一个简单的命令协议来指示我们正在发送用户名。为了简化，我们将只传递一个包含命令名称的字符串，命令名称为`CONNECT`，后跟用户提供的用户名。例如，`CONNECT` `MissIslington`将是我们将发送到服务器的消息，以将用户名`MissIslington`的用户连接到服务器。

一旦我们连接上了，我们只需直接向服务器发送消息，然后服务器会将消息发送给所有已连接的客户端（包括我们自己；如有需要，你可以优化这一点）。为了使应用程序更健壮，你可能想要考虑一个服务器发送回客户端的命令来确认消息已被接收，但为了简洁起见，我们将跳过这一点。

有了这个想法，我们就有足够的内容开始设计我们的服务器了。我们将创建一个类似于上一节所做的一个`ChatServerState`类。一旦客户端连接，我们将等待他们使用`CONNECT`命令提供用户名。假设他们提供了，我们将创建一个任务来监听来自客户端的消息并将它们写入所有其他已连接的客户端。为了跟踪已连接的客户端，我们将保持一个包含已连接用户名到其`StreamWriter`实例的字典。如果一个已连接的用户空闲超过一分钟，我们将断开他们的连接并将他们从字典中移除，同时向其他用户发送消息，告知他们有人离开了聊天。

列表 8.13 一个聊天服务器

```
import asyncio
import logging
from asyncio import StreamReader, StreamWriter

class ChatServer:

    def __init__(self):
        self._username_to_writer = {}

    async def start_chat_server(self, host: str, port: int):
        server = await asyncio.start_server(self.client_connected, host, port)

        async with server:
            await server.serve_forever()

    async def client_connected(self, reader: StreamReader, writer: StreamWriter):❶
        command = await reader.readline()
        print(f'CONNECTED {reader} {writer}')
        command, args = command.split(b' ')
        if command == b'CONNECT':
            username = args.replace(b'\n', b'').decode()
            self._add_user(username, reader, writer)
            await self._on_connect(username, writer)
        else:
            logging.error('Got invalid command from client, disconnecting.')
            writer.close()
            await writer.wait_closed()

    def _add_user(self, username: str, reader:                                   ❷
     StreamReader, writer: StreamWriter):                                        ❷
        self._username_to_writer[username] = writer
        asyncio.create_task(self._listen_for_messages(username, reader))

    async def _on_connect(self, username: str, writer: StreamWriter):            ❸
        writer.write(f'Welcome! {len(self._username_to_writer)} user(s) are online!\n'.encode())
        await writer.drain()
        await self._notify_all(f'{username} connected!\n')

    async def _remove_user(self, username: str):
        writer = self._username_to_writer[username]
        del self._username_to_writer[username]
        try:
            writer.close()
            await writer.wait_closed()
        except Exception as e:
            logging.exception('Error closing client writer, ignoring.', exc_info=e)

    async def _listen_for_messages(self,
                                   username: str,
                                   reader: StreamReader):                        ❹
        try:
            while (data := await asyncio.wait_for(reader.readline(), 60)) != b'':
                await self._notify_all(f'{username}: {data.decode()}')
            await self._notify_all(f'{username} has left the chat\n')
        except Exception as e:
            logging.exception('Error reading from client.', exc_info=e)
            await self._remove_user(username)

    async def _notify_all(self, message: str):                                   ❺
        inactive_users = []
        for username, writer in self._username_to_writer.items():
            try:
                writer.write(message.encode())
                await writer.drain()
            except ConnectionError as e:
                logging.exception('Could not write to client.', exc_info=e)
                inactive_users.append(username)

        [await self._remove_user(username) for username in inactive_users]

async def main():
    chat_server = ChatServer()
    await chat_server.start_chat_server('127.0.0.1', 8000)

asyncio.run(main())
```

❶ 等待客户端提供有效的用户名命令；否则，断开连接。

❷ 存储用户的流写入实例并创建一个任务来监听消息。

❸ 一旦用户连接，通知其他人他们也已连接。

❹ 监听来自客户端的消息并发送给所有其他客户端，等待最多一分钟接收消息。

❺ 向所有已连接的客户端发送消息，移除任何断开连接的用户。

我们的 `ChatServer` 类封装了我们聊天服务器的所有内容，提供了一个干净的接口。主要入口点是 `start_chat_server` 协程。这个协程在指定的主机和端口上启动服务器，并调用 `serve_forever`。对于我们的服务器客户端连接回调，我们使用我们的 `client_connected` 协程。这个协程等待客户端的第一行数据，如果它收到一个有效的 `CONNECT` 命令，它将调用 `_add_user` 然后调用 `_on_connect`；否则，它终止连接。

`_add_user` 函数将用户名和用户的流写入器存储在一个内部字典中，然后创建一个任务来监听来自用户的聊天消息。`_on_connect` 协程向客户端发送一条欢迎消息，然后通知所有其他已连接的客户端用户已连接。

当我们调用 `_add_user` 时，我们为 `_listen_for_messages` 协程创建了一个任务。这个协程是我们应用程序的核心。我们无限循环，从客户端读取消息，直到我们看到一个空行，这表示客户端断开连接。一旦我们收到一条消息，我们就调用 `_notify_all` 将聊天消息发送给所有已连接的客户端。为了满足客户端在空闲一分钟后被断开的要求，我们将 `readline` 协程包装在 `wait_for` 中。如果客户端空闲时间超过一分钟，这将抛出一个 `TimeoutError`。在这种情况下，我们有一个广泛的异常处理子句，它捕获 `TimeoutError` 和抛出的任何其他异常。我们通过从 `_username_to_writer` 字典中删除客户端来处理任何异常，这样我们就停止向他们发送消息。

现在我们有一个完整的服务器，但没有客户端连接，服务器就没有意义。我们将以我们之前编写的命令行 SQL 客户端类似的方式实现客户端。我们将创建一个协程来监听来自服务器的消息并将它们追加到消息存储中，当有新消息到来时重绘屏幕。我们还将输入放在屏幕底部，当用户按下 Enter 键时，我们将消息发送到聊天服务器。

列表 8.14 聊天客户端

```
import asyncio
import os
import logging
import tty
from asyncio import StreamReader, StreamWriter
from collections import deque
from chapter_08.listing_8_5 import create_stdin_reader
from chapter_08.listing_8_7 import *
from chapter_08.listing_8_8 import read_line
from chapter_08.listing_8_9 import MessageStore

async def send_message(message: str, writer: StreamWriter):
    writer.write((message + '\n').encode())
    await writer.drain()

async def listen_for_messages(reader: StreamReader,
                              message_store: MessageStore):                      ❶
    while (message := await reader.readline()) != b'':
        await message_store.append(message.decode())
    await message_store.append('Server closed connection.')

async def read_and_send(stdin_reader: StreamReader,
                        writer: StreamWriter):                                   ❷
    while True:
        message = await read_line(stdin_reader)
        await send_message(message, writer)

async def main():
    async def redraw_output(items: deque):
        save_cursor_position()
        move_to_top_of_screen()
        for item in items:
            delete_line()
            sys.stdout.write(item)
        restore_cursor_position()

    tty.setcbreak(0)
    os.system('clear')
    rows = move_to_bottom_of_screen()

    messages = MessageStore(redraw_output, rows - 1)

    stdin_reader = await create_stdin_reader()
    sys.stdout.write('Enter username: ')
    username = await read_line(stdin_reader)

    reader, writer = await asyncio.open_connection('127.0.0.1', 8000)            ❸

    writer.write(f'CONNECT {username}\n'.encode())
    await writer.drain()

    message_listener = asyncio.create_task(listen_for_messages(reader, messages))❹
    input_listener = asyncio.create_task(read_and_send(stdin_reader, writer))

    try:
        await asyncio.wait([message_listener, input_listener], return_when=asyncio.FIRST_COMPLETED)
    except Exception as e:
        logging.exception(e)
        writer.close()
        await writer.wait_closed()

asyncio.run(main())
```

❶ 监听来自服务器的消息，并将它们追加到消息存储中。

❷ 从用户读取输入，并将其发送到服务器。

❸ 打开到服务器的连接，并发送带有用户名的连接消息。

❹ 创建一个任务来监听消息，并监听输入；等待其中一个完成。

我们首先向用户请求他们的用户名，一旦我们得到一个，我们就向服务器发送我们的`CONNECT`消息。然后，我们创建两个任务：一个用于监听来自服务器的消息，另一个用于持续读取聊天消息并将它们发送到服务器。然后，我们将这两个任务包装在`asyncio.wait`中，等待任何一个先完成。我们这样做是因为服务器可能会断开我们的连接，或者输入监听器可能会抛出异常。如果我们独立地`await`每个任务，我们可能会发现自己陷入了困境。例如，如果服务器断开了我们的连接，如果我们首先`await`了那个任务，我们就无法停止输入监听器。使用`wait`协程可以防止这个问题，因为如果消息监听器或输入监听器完成，我们的应用程序将退出。如果我们想在这里有更健壮的逻辑，我们可以通过检查`wait`返回的`done`和`pending`集合来实现。例如，如果输入监听器抛出了异常，我们可以取消消息监听器任务。

如果你首先运行服务器，然后运行几个聊天客户端，你将能够在客户端发送和接收消息，就像一个正常的聊天应用程序一样。例如，两个连接到聊天的用户可能会产生以下输出：

```
Welcome! 1 user(s) are online!
MissIslington connected!
SirBedevere connected!
SirBedevere: Is that your nose?
MissIslington: No, it's a false one!
```

我们构建了一个聊天服务器和客户端，它可以仅使用一个线程同时处理多个用户的连接。这个应用程序可以更加健壮。例如，你可能想要考虑在失败时重试消息发送或一个协议来确认客户端已收到消息。将这个应用程序变成一个生产级别的应用相当复杂，并且超出了本书的范围，尽管这可能是一个有趣的练习，因为有许多故障点需要考虑。通过使用我们在本例中探索的类似概念，你将能够创建满足你需求的健壮的客户端和服务器应用程序。

## 摘要

+   我们已经学会了如何使用低级别的传输和协议 API 构建简单的 HTTP 客户端。这些 API 是高级流异步 io 流 API 的基础，通常不推荐用于通用用途。

+   我们已经学会了如何使用`StreamReader`和`StreamWriter`类来构建网络应用程序。这些高级 API 是异步 io 中处理流的推荐方法。

+   我们已经学会了如何使用流来创建非阻塞的命令行应用程序，这些应用程序可以在后台运行任务的同时保持对用户输入的响应。

+   我们已经学会了如何使用`start_server`协程来创建服务器。这种方法是异步 io 中创建服务器的推荐方式，而不是直接使用套接字。

+   我们已经学会了如何使用流和服务器创建响应式的客户端和服务器应用程序。利用这些知识，我们可以创建基于网络的程序，例如聊天服务器和客户端。
