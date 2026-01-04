# 3 一个基本的 asyncio 应用程序

本章涵盖了

+   使用套接字在网络中传输数据

+   使用 telnet 与基于套接字的应用程序通信

+   使用选择器构建非阻塞套接字的简单事件循环

+   创建一个支持多个连接的非阻塞回声服务器

+   在任务中处理异常

+   向 asyncio 应用程序添加自定义关闭逻辑

在第一章和第二章中，我们介绍了协程、任务和事件循环。我们还探讨了如何并发运行长时间操作，并探索了一些简化此过程的 asyncio API。然而，到目前为止，我们只使用`sleep`函数模拟了长时间操作。

由于我们希望构建的不仅仅是演示应用程序，我们将使用一些现实世界的阻塞操作来演示如何创建一个可以同时处理多个用户的服务器。我们只使用一个线程来完成这个任务，这将比涉及线程或多个进程的其他解决方案更高效、更简单。我们将利用我们对协程、任务和 asyncio API 方法的知识，使用套接字构建一个可工作的命令行回声服务器应用程序来演示这一点。到本章结束时，你将能够使用 asyncio 构建基于套接字的网络应用程序，这些应用程序可以使用一个线程同时处理多个用户。

首先，我们将学习如何使用阻塞套接字发送和接收数据的基础知识。然后，我们将使用这些套接字尝试构建一个多客户端回声服务器。在这个过程中，我们将证明仅使用单个线程无法构建同时为多个客户端正确工作的回声服务器。然后，我们将学习如何通过使套接字非阻塞并使用操作系统的事件通知系统来解决这些问题。这将帮助我们理解 asyncio 事件循环的底层机制。然后，我们将使用 asyncio 的非阻塞套接字协程来允许多个客户端正确连接。这个应用程序将允许多个用户同时连接，让他们能够并发地发送和接收消息。最后，我们将向我们的应用程序添加自定义关闭逻辑，以便当我们的服务器关闭时，我们给正在传输的消息一些时间来完成。

## 3.1 与阻塞套接字一起工作

在第一章中，我们介绍了套接字的概念。回想一下，套接字是一种在网络中读写数据的方式。我们可以将套接字想象成一个邮箱：我们放入一封信，它就会被送到收件人的地址。收件人可以阅读那封信，并可能给我们回一封信。

为了开始，我们将创建主邮箱套接字，我们将称之为服务器套接字。这个套接字将首先接受来自想要与我们通信的客户端的连接消息。一旦我们的服务器套接字确认了这个连接，我们将创建一个我们可以用来与客户端通信的套接字。这意味着我们的服务器开始看起来更像一个拥有多个邮政信箱的邮局，而不仅仅是单个邮箱。客户端仍然可以被视为拥有一个单独的邮箱，因为他们将有一个套接字来与我们通信。当客户端连接到我们的服务器时，我们为他们提供一个邮政信箱。然后我们使用那个邮政信箱来发送和接收来自该客户端的消息（见图 3.1）。

![03-01](img/03-01.png)

图 3.1 客户端连接到我们的服务器套接字。然后服务器创建一个新的套接字来与客户端通信。

我们可以使用 Python 内置的 socket 模块来创建这个服务器套接字。此模块提供了读取、写入和操作套接字的功能。要开始创建套接字，我们将创建一个简单的服务器，该服务器监听来自客户端的连接，并在成功连接时打印一条消息。此套接字将绑定到主机名和端口号，并将作为任何客户端将与之通信的主要“服务器套接字”。

创建套接字需要几个步骤。我们首先使用`socket`函数创建一个套接字：

```
import socket

server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
```

在这里，我们向套接字函数指定了两个参数。第一个是`socket.AF_INET`——这告诉我们我们的套接字将能够与哪种类型的地址交互；在这种情况下是一个主机名和一个端口号。第二个是`socket.SOCK_STREAM`；这意味着我们使用 TCP 协议进行通信。

什么是 TCP 协议？

TCP，或传输控制协议，是一种设计用于在网络中在应用程序之间传输数据的协议。这个协议在设计时考虑了可靠性。它执行错误检查，按顺序交付数据，并在需要时重新传输数据。这种可靠性是以一些开销为代价的。绝大多数的 Web 都是建立在 TCP 之上的。TCP 与 UDP，或用户数据报协议相对，UDP 可靠性较低，但比 TCP 有更少的开销，并且通常性能更好。本书将专门关注 TCP 套接字。

我们还调用`setsockopt`来设置`SO_REUSEADDR`标志为`1`。这将允许我们在停止和重新启动应用程序后重用端口号，避免任何“地址已在使用”的错误。如果我们不这样做，操作系统可能需要一些时间来解绑此端口，并且我们的应用程序可能无法无错误地启动。

调用`socket.socket`允许我们创建一个套接字，但我们还不能与之通信，因为我们还没有将其绑定到客户端可以与之交谈的地址（我们的邮局需要一个地址！）。对于这个例子，我们将套接字绑定到我们自己的计算机上的地址`127.0.0.1`，并且我们将选择一个任意的端口号 8000：

```
address = (127.0.0.1, 8000)
server_socket.bind(server_address)
```

现在我们已经将套接字设置在地址 127.0.0.1:8000 上。这意味着客户端将能够使用此地址向我们的服务器发送数据，如果我们向客户端写入数据，它们将看到这是数据来源的地址。

接下来，我们需要积极监听想要连接到我们服务器的客户端的连接。为此，我们可以在我们的套接字上调用 listen 方法。这告诉套接字监听传入的连接，这将允许客户端连接到我们的服务器套接字。然后，我们通过在套接字上调用 accept 方法等待连接。此方法将阻塞，直到我们获得连接，当我们这样做时，它将返回一个连接和连接客户端的地址。连接只是另一个我们可以用来从客户端读取数据和向客户端写入数据的套接字：

```
server_socket.listen()
connection, client_address = server_socket.accept()
```

通过这些组件，我们拥有了创建基于套接字的等待连接并打印消息的服务器应用程序所需的所有构建块。

列表 3.1 启动服务器并监听连接

```
import socket

server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)    ❶
server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

server_address = ('127.0.0.1', 8000)                                 ❷
server_socket.bind(server_address)                                   ❸
server_socket.listen()

connection, client_address = server_socket.accept()                  ❹
print(f'I got a connection from {client_address}!')
```

❶ 创建一个 TCP 服务器套接字。

❷ 将套接字地址设置为 127.0.0.1:8000。

❸ 监听连接或“开设邮局”。

❹ 等待连接并为客户端分配一个邮政信箱。

在前面的列表中，当客户端连接时，我们获得他们的连接套接字以及他们的地址，并打印出我们已获得连接。

因此，现在我们已经构建了这个应用程序，我们如何连接到它来测试它？虽然有很多工具可以做到这一点，但在本章中，我们将使用 telnet 命令行应用程序。

## 3.2 使用 Telnet 连接到服务器

我们接受连接的简单示例没有给我们提供连接的方法。有许多命令行应用程序可以读取和写入服务器上的数据，但一个流行且存在已久的应用程序是 Telnet。

Telnet 首次于 1969 年开发，缩写为“远程网络”。Telnet 建立与指定服务器的 TCP 连接。一旦这样做，就会建立一个终端，我们可以自由地发送和接收字节，所有这些都会在终端中显示。

在 Mac OS 上，您可以使用 Homebrew 通过命令 `brew install telnet` 安装 telnet（有关安装 Homebrew 的信息，请参阅 [`brew.sh/`](https://brew.sh/)）。在 Linux 发行版中，您需要使用系统包管理器来安装（例如 `apt-get install telnet` 或类似命令）。在 Windows 上，PuTTY 是最佳选择，您可以从 [`putty.org`](https://putty.org) 下载它。

注意：在使用 PuTTY 时，您需要将此书中的代码示例的本地行编辑打开，以便它们能够正常工作。为此，请转到 PuTTY 配置窗口左侧的 *Terminal*，并将 *Local line editing* 设置为 *Force on*。

要连接到列表 3.1 中构建的服务器，我们可以在命令行中使用 Telnet 命令并指定我们想要连接到本地主机上的端口 8000：

```
telnet localhost 8000
```

一旦这样做，我们将在我们的终端上看到一些输出，告诉我们我们已经成功连接。然后 Telnet 将显示一个光标，这允许我们输入并选择 [Enter] 来向服务器发送数据。

```
telnet localhost 8000
Trying 127.0.0.1...
Connected to localhost.
Escape character is '^]'.
```

在我们的服务器应用程序的控制台输出中，我们现在应该看到以下输出，显示我们已经与我们的 Telnet 客户端建立了连接：

```
I got a connection from ('127.0.0.1', 56526)!
```

你还会在服务器代码退出时看到一条 `Connection closed by foreign host` 消息，这表明服务器已经关闭了与我们的客户端的连接。我们现在有了一种连接到服务器并从它那里写入和读取字节的方法，但我们的服务器本身不能读取或发送任何数据。我们可以通过使用客户端套接字的 `sendall` 和 `recv` 方法来实现这一点。

### 3.2.1 从套接字读取和写入数据

现在我们已经创建了一个能够接受连接的服务器，让我们来探讨如何从我们的连接中读取数据。套接字类有一个名为 `recv` 的方法，我们可以使用它从特定的套接字获取数据。这个方法接受一个整数，表示我们在给定时间内希望读取的字节数。这是很重要的，因为我们不能一次从套接字中读取所有数据；我们需要缓冲直到达到输入的末尾。

在这种情况下，我们将输入的结束视为回车符加换行符或 `'\r\n'`。这是当用户在 telnet 中按下 [Enter] 键时附加到输入的内容。为了演示缓冲区如何与短消息一起工作，我们将故意设置一个较低的缓冲区大小。在实际应用中，我们会使用更大的缓冲区大小，例如 1024 字节。我们通常会想要更大的缓冲区大小，因为这将利用操作系统级别的缓冲，这比在应用程序中做更有效率。

列表 3.2 从套接字读取数据

```
import socket

server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

server_address = ('127.0.0.1', 8000)
server_socket.bind(server_address)
server_socket.listen()

try:
    connection, client_address = server_socket.accept()
    print(f'I got a connection from {client_address}!')

    buffer = b''

    while buffer[-2:] != b'\r\n':
        data = connection.recv(2)
        if not data:
            break
        else:
            print(f'I got data: {data}!')
            buffer = buffer + data

    print(f"All the data is: {buffer}")
finally:
    server_socket.close()
```

在前面的列表中，我们像之前一样使用 `server_socket.accept` 等待连接。一旦我们得到一个连接，我们尝试接收两个字节并将它们存储在我们的缓冲区中。然后，我们进入一个循环，检查每次迭代以查看我们的缓冲区是否以回车符和换行符结尾。如果不是，我们再获取两个字节并打印出我们接收的字节，并将它们追加到缓冲区中。如果我们得到 `'\r\n'`，那么我们结束循环并打印出我们从客户端收到的完整消息。我们还在 `finally` 块中关闭服务器套接字。这确保了即使在读取数据时发生异常，我们也会关闭连接。如果我们使用 telnet 连接到这个应用程序并发送消息 `'testing123'`，我们会看到以下输出：

```
I got a connection from ('127.0.0.1', 49721)!
I got data: b'te'!
I got data: b'st'!
I got data: b'in'!
I got data: b'g1'!
I got data: b'23'!
I got data: b'\r\n'!
All the data is: b'testing123\r\n'
```

现在，我们能够从套接字中读取数据，但我们是怎样将数据写回客户端的呢？套接字有一个名为 `sendall` 的方法，它将消息写回客户端。我们可以将列表 3.2 中的代码进行适配，通过调用 `connection.sendall` 并将缓冲区传递给它，来回显客户端发送给我们的消息：

```
    while buffer[-2:] != b'\r\n':
        data = connection.recv(2)
        if not data:
            break
        else:
            print(f'I got data: {data}!')
            buffer = buffer + data
    print(f"All the data is: {buffer}")
    connection.sendall(buffer)
```

现在我们连接到这个应用程序并向它发送一个来自 Telnet 的消息，我们应该看到这条消息在我们的 Telnet 终端上打印出来。我们已经使用套接字创建了一个非常基础的回显服务器！

目前这个应用程序一次只处理一个客户端，但多个客户端可以连接到单个服务器套接字。让我们修改这个示例，以允许同时连接多个客户端。在这个过程中，我们将展示我们如何无法正确地使用阻塞套接字来支持多个客户端。

### 3.2.2 允许多个连接和阻塞的风险

监听模式下的套接字允许同时进行多个客户端连接。这意味着我们可以反复调用 `socket.accept`，每次客户端连接时，我们都会得到一个新的连接套接字，用于读取和写入数据到该客户端。有了这个知识，我们可以直接将之前的示例修改为处理多个客户端。我们无限循环，调用 `socket.accept` 来监听新的连接。每次我们得到一个连接，我们就将它追加到迄今为止我们得到的连接列表中。然后，我们遍历每个连接，接收传入的数据，并将这些数据写回客户端连接。

列表 3.3 允许多个客户端连接

```
import socket

server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

server_address = ('127.0.0.1', 8000)
server_socket.bind(server_address)
server_socket.listen()

connections = []

try:
    while True:
        connection, client_address = server_socket.accept()
        print(f'I got a connection from {client_address}!')
        connections.append(connection)
        for connection in connections:
            buffer = b''

            while buffer[-2:] != b'\r\n':
                data = connection.recv(2)
                if not data:
                    break
                else:
                    print(f'I got data: {data}!')
                    buffer = buffer + data

            print(f"All the data is: {buffer}")

            connection.send(buffer)
finally:
    server_socket.close()
```

我们可以通过使用 telnet 建立一个连接并输入一条消息来尝试这个。然后，一旦我们这样做，我们就可以使用第二个 telnet 客户端并发送另一条消息。然而，如果我们这样做，我们马上就会注意到一个问题。我们的第一个客户端将正常工作，并回显我们预期的消息，但第二个客户端不会接收到任何回显。这是由于套接字的默认阻塞行为。`accept` 和 `recv` 方法会在接收到数据之前阻塞。这意味着一旦第一个客户端连接，我们就会阻塞等待它发送它的第一个回显消息给我们。这导致其他客户端陷入等待下一次循环迭代的困境，而这只有在第一个客户端发送数据给我们之后才会发生（图 3.2）。

![03-02](img/03-02.png)

图 3.2 在阻塞套接字的情况下，客户端 1 连接，但客户端 2 被阻塞，直到客户端 1 发送数据。

这显然不是一个令人满意的用户体验；我们创建了一个在用户超过一个时无法正确扩展的东西。我们可以通过将我们的套接字设置为非阻塞模式来解决这个问题。当我们标记套接字为非阻塞时，其方法在移动到执行下一行代码之前不会阻塞等待接收数据。

## 3.3 使用非阻塞套接字

我们之前的回声服务器允许多个客户端连接；然而，当连接超过一个时，我们遇到了一个问题，其中一个客户端可能会使其他客户端等待它发送数据。我们可以通过将套接字置于非阻塞模式来解决此问题。当我们这样做时，任何会阻塞的方法调用，如`recv`，都会立即返回。如果套接字有数据准备好处理，那么我们将像在阻塞套接字中一样得到数据返回。如果没有，套接字会立即通知我们它没有准备好任何数据，我们可以自由地继续执行其他代码。

列表 3.4 创建非阻塞套接字

```
import socket

server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
server_socket.bind(('127.0.0.1', 8000))
server_socket.listen()
server_socket.setblocking(False)
```

基本上，创建一个非阻塞套接字与创建一个阻塞套接字没有区别，只是我们必须使用`setblocking`方法将`False`作为参数。默认情况下，套接字将具有此值设置为`True`，表示它是阻塞的。现在让我们看看我们在原始应用程序中这样做会发生什么。这能解决问题吗？

列表 3.5 非阻塞服务器的第一次尝试

```
import socket

server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

server_address = ('127.0.0.1', 8000)
server_socket.bind(server_address)
server_socket.listen()
server_socket.setblocking(False)                             ❶

connections = []

try:
    while True:
        connection, client_address = server_socket.accept()
        connection.setblocking(False)                        ❷
        print(f'I got a connection from {client_address}!')
        connections.append(connection)

        for connection in connections:
            buffer = b''

            while buffer[-2:] != b'\r\n':
                data = connection.recv(2)
                if not data:
                    break
                else:
                    print(f'I got data: {data}!')
                    buffer = buffer + data

            print(f"All the data is: {buffer}")
            connection.send(buffer)
finally:
    server_socket.close()
```

❶ 将服务器套接字标记为非阻塞。

❷ 将客户端套接字标记为非阻塞。

当我们运行列表 3.5 时，我们会立即注意到一些不同。我们的应用程序几乎立即崩溃！我们会收到一个`BlockingIOError`异常，因为我们的服务器套接字还没有连接，因此没有数据可以处理：

```
Traceback (most recent call last):
  File "echo_server.py", line 14, in <module>
    connection, client_address = server_socket.accept()
  File " python3.8/socket.py", line 292, in accept
    fd, addr = self._accept()
BlockingIOError: [Errno 35] Resource temporarily unavailable
```

这是一种套接字以某种不太直观的方式告诉我们，“我没有数据，稍后再调用我。”我们没有简单的方法来判断套接字是否现在有数据，所以一种解决方案是简单地捕获异常，忽略它，并继续循环，直到我们有数据。使用这种策略，我们将不断地尽可能快地检查新的连接和数据。这应该解决我们的阻塞套接字回声服务器存在的问题。

列表 3.6 捕获并忽略阻塞 IO 错误

```
import socket

server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

server_address = ('127.0.0.1', 8000)
server_socket.bind(server_address)
server_socket.listen()
server_socket.setblocking(False)

connections = []

try:
    while True:
        try:
            connection, client_address = server_socket.accept()
            connection.setblocking(False)
            print(f'I got a connection from {client_address}!')
            connections.append(connection)
        except BlockingIOError:
            pass

        for connection in connections:
            try:
                buffer = b''

                while buffer[-2:] != b'\r\n':
                    data = connection.recv(2)
                    if not data:
                        break
                    else:
                        print(f'I got data: {data}!')
                        buffer = buffer + data

                print(f"All the data is: {buffer}")
                connection.send(buffer)
            except BlockingIOError:
                pass

finally:
    server_socket.close()
```

每当我们通过无限循环的一次迭代，我们的`accept`或`recv`调用都不会阻塞，我们要么立即抛出一个我们忽略的异常，要么有数据准备好处理，然后我们处理它。这个循环的每次迭代都很快，我们永远不会依赖于任何人发送数据来执行下一行代码。这解决了我们的阻塞服务器问题，并允许多个客户端并发连接和发送数据。

这种方法有效，但代价是代码质量。在我们可能还没有数据的情况下捕获异常会很快变得冗长，并且可能存在错误风险。第二个问题是资源问题。如果你在笔记本电脑上运行这个程序，你可能会注意到几秒钟后风扇开始变得更响。这个应用程序将始终使用我们 CPU 处理能力的近 100%（图 3.3）。这是因为我们一直在循环中尽可能快地捕获异常，导致了一个 CPU 密集型的工作负载。

![03-03](img/03-03.png)

图 3.3 当循环捕获异常时，CPU 使用率会飙升到 100%并保持在那里。

之前，我们提到了操作系统特定的通知系统，这些系统可以在套接字有我们可以操作的数据时通知我们。这些系统依赖于硬件级别的通知，并且不涉及我们刚才所做的轮询，即使用 `while` 循环。Python 内置了一个用于使用此事件通知系统的库。接下来，我们将使用这个库来解决我们的 CPU 利用率问题，并为套接字事件构建一个迷你事件循环。

## 3.4 使用 selectors 模块构建套接字事件循环

操作系统内置了高效的 API，允许我们监视套接字以获取传入数据和其它事件。虽然实际的 API 依赖于操作系统（如 kqueue、epoll 和 IOCP 是一些常见的例子），但所有这些 I/O 通知系统都基于相似的概念。我们向它们提供一个我们想要监视事件的套接字列表，操作系统会明确地告诉我们套接字何时有数据，而不是不断地检查每个套接字是否有数据。

因为这是在硬件级别实现的，所以在监控期间使用的 CPU 利用率非常低，从而允许高效地使用资源。这些通知系统是 asyncio 实现并发性的核心。了解它是如何工作的，让我们看到了 asyncio 的底层机制是如何运作的。

事件通知系统根据操作系统而有所不同。幸运的是，Python 的 `selectors` 模块进行了抽象，这样我们就可以在代码运行的任何地方获取适当的事件。这使得我们的代码可以在不同的操作系统之间移植。

这个库公开了一个名为 `BaseSelector` 的抽象基类，它为每个事件通知系统提供了多个实现。它还包含一个 `DefaultSelector` 类，该类会自动选择对我们系统最有效的实现。

`BaseSelector` 类包含重要的概念。第一个是 *注册*。当我们对获取通知的套接字感兴趣时，我们将它注册到选择器中，并告诉它我们感兴趣的事件。这些事件包括读取和写入。相反，我们也可以注销不再感兴趣的套接字。

第二个主要概念是 *选择*。`select` 将会阻塞，直到发生一个事件，一旦发生，调用将返回一个列表，其中包含准备好处理的事件套接字以及触发该事件的那个事件。它还支持超时，在指定时间后返回一个空的事件集。

给定这些构建块，我们可以创建一个非阻塞的回声服务器，它不会对我们的 CPU 造成压力。一旦我们创建了服务器套接字，我们将将其注册到默认选择器，以便监听来自客户端的任何连接。然后，每当有人连接到我们的服务器套接字时，我们将客户端的连接套接字注册到选择器，以便监视任何发送的数据。如果我们从不是服务器套接字的套接字接收到数据，我们知道它来自已发送数据的客户端。然后我们接收这些数据并将其写回客户端。我们还将添加一个超时来演示，在我们等待事情发生的同时，我们可以执行其他代码。

列表 3.7 使用选择器构建非阻塞服务器

```
import selectors
import socket
from selectors import SelectorKey
from typing import List, Tuple

selector = selectors.DefaultSelector()

server_socket = socket.socket()
server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

server_address = ('127.0.0.1', 8000)
server_socket.setblocking(False)
server_socket.bind(server_address)
server_socket.listen()

selector.register(server_socket, selectors.EVENT_READ)

while True:
    events: List[Tuple[SelectorKey, int]] = selector.select(timeout=1)  ❶

    if len(events) == 0:                                                ❷
        print('No events, waiting a bit more!')

    for event, _ in events:
        event_socket = event.fileobj                                    ❸

        if event_socket == server_socket:                               ❹
            connection, address = server_socket.accept()
            connection.setblocking(False)
            print(f"I got a connection from {address}")
            selector.register(connection, selectors.EVENT_READ)         ❺
        else:
            data = event_socket.recv(1024)                              ❻
            print(f"I got some data: {data}")
            event_socket.send(data)
```

❶ 创建一个在 1 秒后超时的选择器。

❷ 如果没有事件发生，则打印出来。这发生在超时发生时。

❸ 获取事件套接字，它存储在 fileobj 字段中。

❹ 如果事件套接字与服务器套接字相同，我们知道这是一个连接尝试。

❺ 使用我们的选择器注册已连接的客户端。

❻ 如果事件套接字不是服务器套接字，则从客户端接收数据并将其回显。

当我们运行列表 3.7 时，除非我们得到连接事件，否则大约每秒会打印出“没有事件，再等一会儿！”除非我们得到连接事件。一旦我们得到连接，我们将该连接注册为监听读取事件。然后，如果客户端发送数据给我们，我们的选择器将返回一个事件，表示我们有数据准备好，我们可以使用`socket.recv`读取它。

这是一个完全功能的回声服务器，支持多个客户端。这个服务器没有阻塞问题，因为我们只有在有数据要处理时才会读取或写入数据。它还非常节省 CPU 资源，因为我们正在使用操作系统的有效事件通知系统（图 3.4）。

![03-04](img/03-04.png)

图 3.4 使用选择器的回声服务器 CPU 图。使用此方法时，利用率在 0 和 1%之间徘徊。

我们所构建的类似于 asyncio 事件循环在底层所做的大部分工作。在这种情况下，重要的事件是套接字接收数据。我们的事件循环和 asyncio 事件循环的每次迭代都是由套接字事件发生或超时触发循环迭代的。在 asyncio 事件循环中，当这两者中的任何一个发生时，等待运行的协程将执行，直到它们完成或遇到下一个`await`语句。当我们在一个使用非阻塞套接字的协程中遇到`await`时，它将注册该套接字到系统的选择器，并跟踪协程暂停等待结果。我们可以将此概念转换为伪代码：

```
paused = []
ready = []

while True:
    paused, new_sockets = run_ready_tasks(ready)
selector.register(new_sockets)
    timeout = calculate_timeout()
    events = selector.select(timeout)
    ready = process_events(events)
```

我们运行任何准备就绪的协程，直到它们在 `await` 语句上暂停，并将它们存储在 `paused` 数组中。我们还跟踪任何需要从运行这些协程中监视的新套接字，并将它们注册到选择器中。然后我们计算调用 `select` 时所需的超时时间。虽然这个超时计算有些复杂，但它通常是在查看我们计划在特定时间或特定持续时间运行的计划任务。一个例子是 `asyncio.sleep`。然后我们调用 select 并等待任何套接字事件或超时。一旦发生其中之一，我们就处理这些事件，并将它们转换成可以运行的协程列表。

我们构建的事件循环仅用于套接字事件，但它展示了使用选择器注册我们关心的套接字的主要概念，只有在需要处理的事情发生时才会被唤醒。我们将在本书的末尾更深入地了解如何构建自定义事件循环。

现在，我们已经理解了使 asyncio 运转的大部分机制。然而，如果我们仅仅使用选择器来构建我们的应用程序，我们就可能需要实现自己的事件循环来实现与 asyncio 提供的相同的功能。为了了解如何使用 asyncio 实现这一点，让我们将我们所学的内容翻译成 `async` `/` `await` 代码，并使用为我们已经实现的事件循环。

## 3.5 在 asyncio 事件循环上的回声服务器

与 `select` 一起工作对于大多数应用程序来说太低级了。我们可能希望在等待套接字数据到来时，让代码在后台运行，或者我们可能希望在计划中运行后台任务。如果我们只使用选择器来做这件事，我们很可能会构建自己的事件循环，而 asyncio 已经提供了一个现成的、很好地实现的事件循环可供使用。此外，协程和任务在选择器之上提供了抽象，这使得我们的代码更容易实现和维护，因为我们根本不需要考虑选择器。

现在我们对 asyncio 事件循环的工作原理有了更深入的了解，让我们再次构建我们在上一节中构建的回声服务器，这次我们将使用协程和任务来构建它。我们仍然会使用低级套接字来完成这项工作，但我们将使用基于 asyncio 的 API 来管理它们，这些 API 返回协程。我们还将向我们的回声服务器添加一些更多功能，以展示几个关键概念，以说明 asyncio 的工作方式。

### 3.5.1 套接字事件循环协程

由于套接字是一个相对低级的概念，处理它们的方法就在 asyncio 的事件循环本身。我们将想要与之合作的三个主要协程是：`sock_accept`、`sock_recv` 和 `sock_sendall`。这些方法与我们在之前使用的套接字方法类似，但它们接受一个套接字作为参数，并返回我们可以 `await` 直到有数据可以处理的协程。

让我们从 `sock_accept` 开始。这个协程类似于我们在第一次实现中看到的 `socket.accept` 方法。此方法将返回一个包含套接字连接和客户端地址的元组（一个存储有序值序列的数据结构）。我们传入我们感兴趣的套接字，然后我们可以 `await` 返回的协程。一旦该协程完成，我们就会得到我们的连接和地址。这个套接字必须是非阻塞的，并且应该已经绑定到一个端口：

```
connection, address = await loop.sock_accept(socket)
```

`sock_recv` 和 `sock_sendall` 的调用方式类似于 `sock_accept`。它们接受一个套接字，然后我们可以 `await` 结果。`sock_recv` 将 `await` 直到套接字有我们可以处理的数据。`sock_sendall` 接受一个套接字和我们想要发送的数据，并将等待直到所有我们想要发送到套接字的数据都已发送，并在成功时返回 `None`：

```
data = await loop.sock_recv(socket)
success = await loop.sock_sendall(socket, data)
```

使用这些构建块，我们将能够将我们之前的方法转换为使用协程和任务的方法。

### 3.5.2 设计 asyncio 回显服务器

在第二章中，我们介绍了协程和任务。那么我们应该在何时只使用协程，在何时将协程包装在任务中以用于我们的回显服务器？让我们检查我们希望我们的应用程序如何行为，以便做出这个决定。

让我们从我们希望在应用程序中监听连接的方式开始。当我们正在监听连接时，我们一次只能处理一个连接，因为 `socket.accept` 只会给我们一个客户端连接。在幕后，如果我们在同一时间收到多个连接，传入的连接将被存储在一个称为 *backlog* 的队列中，但在这里，我们不会深入探讨它是如何工作的。

由于我们不需要同时处理多个连接，一个无限循环的单个协程是有意义的。这将允许我们在等待连接时，其他代码可以并发运行。我们将定义一个名为 `listen_for_connections` 的协程，它将无限循环并监听任何传入的连接：

```
async def listen_for_connections(server_socket: socket,
                                 loop: AbstractEventLoop):
    while True:
        connection, address = await loop.sock_accept(server_socket)
        connection.setblocking(False)
        print(f"Got a connection from {address}")
```

现在我们已经有了用于监听连接的协程，那么如何读取和写入已连接客户端的数据呢？这应该是一个协程，还是我们将其包装在任务中的协程？在这种情况下，我们将有多个连接，每个连接都可能随时向我们发送数据。我们不希望等待一个连接的数据而阻塞另一个连接，因此我们需要从多个客户端并发地读取和写入数据。由于我们需要同时处理多个连接，为每个连接创建一个读取和写入数据的任务是有意义的。对于每个我们获得的连接，我们将创建一个任务来从该连接读取数据并写入数据。

我们将创建一个名为 `echo` 的协程，该协程负责处理连接的数据。这个协程将无限循环地监听来自客户端的数据。一旦它接收到数据，它就会将其发送回客户端。

然后，在`listen_for_connections`中，我们将为每个接收到的连接创建一个新的任务，该任务封装了我们的`echo`协程。有了这两个协程定义，我们现在拥有了构建异步 io 回显服务器所需的一切。

列表 3.8 构建异步 io 回显服务器

```
import asyncio
import socket
from asyncio import AbstractEventLoop
async def echo(connection: socket,
               loop: AbstractEventLoop) -> None:
    while data := await loop.sock_recv(connection, 1024):                ❶
        await loop.sock_sendall(connection, data)                        ❷

async def listen_for_connection(server_socket: socket,
                                loop: AbstractEventLoop):
    while True:
        connection, address = await loop.sock_accept(server_socket)
        connection.setblocking(False)
        print(f"Got a connection from {address}")
        asyncio.create_task(echo(connection, loop))                      ❸

async def main():
    server_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    server_address = ('127.0.0.1', 8000)
    server_socket.setblocking(False)
    server_socket.bind(server_address)
    server_socket.listen()

    await listen_for_connection(server_socket, asyncio.get_event_loop()) ❹

asyncio.run(main())
```

❶ 无限循环等待客户端连接的数据

❷ 一旦我们有数据，就将其发送回那个客户端。

❸ 每当我们得到一个连接时，创建一个回显任务来监听客户端数据。

❹ 启动协程以监听连接。

前面的代码架构看起来像图 3.5。我们有一个协程`listen_for_connection`在监听连接。一旦客户端连接，我们的协程为每个客户端产生一个`echo`任务，然后监听数据并将其写回客户端。

![03-05](img/03-05.png)

图 3.5 协程监听连接为每个接收到的连接产生一个任务。

当我们运行这个应用程序时，我们将能够同时连接多个客户端并发地向它们发送数据。在底层，这所有的一切都是使用我们在之前看到的选择器，所以我们的 CPU 利用率保持很低。

我们现在已经使用 asyncio 完全构建了一个功能齐全的回显服务器！那么我们的实现是否没有错误？结果证明，我们设计这个回显服务器的方式在回显任务失败时确实存在一个问题，我们需要处理。

### 3.5.3 处理任务中的错误

网络连接通常不可靠，我们可能在应用程序代码中遇到我们不期望的异常。如果读取或写入客户端失败并抛出异常，我们的应用程序会如何表现？为了测试这一点，让我们改变`echo`的实现，当客户端传递给我们一个特定的关键字时抛出异常：

```
async def echo(connection: socket,
               loop: AbstractEventLoop) -> None:
    while data := await loop.sock_recv(connection, 1024):
        if data == b'boom\r\n':
            raise Exception("Unexpected network error")
        await loop.sock_sendall(connection, data)
```

现在，每当一个客户端发送“boom”给我们时，我们将抛出一个异常，我们的任务将会崩溃。那么，当我们把一个客户端连接到我们的服务器并发送这条消息时会发生什么？我们会看到一个带有如下警告的回溯：

```
Task exception was never retrieved
future: <Task finished name='Task-2' coro=<echo() done, defined at asyncio_echo.py:5> exception=Exception('Unexpected network error')>
Traceback (most recent call last):
  File "asyncio_echo.py", line 9, in echo
    raise Exception("Unexpected network error")
Exception: Unexpected network error
```

这里重要的是`Task` `exception` `was` `never` `retrieved`。这意味着什么？当一个任务内部抛出异常时，该任务被认为已经完成，其结果是一个异常。这意味着不会向上抛出异常。此外，我们这里没有清理。如果这个异常被抛出，我们无法对任务失败做出反应，因为我们从未检索到异常。

要让异常传达到我们这里，我们必须在`await`表达式中使用任务。当我们等待一个失败的任务时，异常将在我们执行`await`的地方被抛出，并且回溯将反映这一点。如果我们不在应用程序的某个地方等待任务，我们就有可能永远看不到任务抛出的异常。虽然我们在示例中看到了异常输出，这可能会让我们认为这不是一个大问题，但我们可以以微妙的方式改变我们的应用程序，以至于我们永远不会看到这条消息。

作为这个的演示，让我们假设，我们不是忽略在`listen_for_connections`中创建的回显任务，而是像这样在列表中跟踪它们：

```
tasks = []

async def listen_for_connection(server_socket: socket,
                                loop: AbstractEventLoop):
    while True:
        connection, address = await loop.sock_accept(server_socket)
        connection.setblocking(False)
        print(f"Got a connection from {address}")
        tasks.append(asyncio.create_task(echo(connection, loop)))
```

人们会期望这会像以前一样表现。如果我们发送“boom”消息，我们会看到异常被打印出来，同时还会有一条警告说我们从未检索到任务异常。然而，情况并非如此，因为我们实际上什么都不会打印出来，直到我们强制终止我们的应用程序！

这是因为我们保留了对任务的引用。asyncio 只能在任务被垃圾回收时打印出失败任务的这条消息和跟踪信息。这是因为它没有方法来判断该任务是否会在应用程序的某个其他点被等待，从而引发异常。由于这些复杂性，我们可能需要`await`我们的任务或处理所有任务可能抛出的异常。那么，我们如何在我们的回显服务器中做到这一点呢？

我们可以做的第一件事是在我们的回显协程代码中包裹一个`try/catch`语句，记录异常，并关闭连接：

```
import logging

async def echo(connection: socket,
               loop: AbstractEventLoop) -> None:
    try:
        while data := await loop.sock_recv(connection, 1024):
            print('got data!')
            if data == b'boom\r\n':
                raise Exception("Unexpected network error")
            await loop.sock_sendall(connection, data)
    except Exception as ex:
        logging.exception(ex)
    finally:
        connection.close()
```

这将解决由异常引起的即时问题，我们的服务器会抱怨任务异常从未被检索，因为我们已经在协程中处理了它。它还会在`finally`块中正确关闭套接字，这样在失败的情况下我们就不会留下悬而未决的未关闭异常。

重要的是要注意，这个实现将在应用程序关闭时正确关闭我们打开的任何客户端连接。为什么是这样？在第二章中，我们注意到`asyncio.run`将在我们的应用程序关闭时取消我们剩余的所有任务。我们还了解到，当我们取消一个任务时，每次我们尝试`await`它时都会抛出一个`CancelledError`。

这里重要的是要注意异常被抛出的位置。如果我们的任务正在等待一个如`await loop.sock_recv`这样的语句，并且我们取消了这个任务，那么`await loop.sock_recv`行会抛出一个`CancelledError`。这意味着在上面的情况下，我们的`finally`块将被执行，因为我们取消任务时在`await`表达式中抛出了异常。如果我们将异常块改为捕获并记录这些异常，你将看到每个创建的任务都会有一个`CancelledError`。

我们现在已经处理了当我们的回显任务失败时处理错误的问题。如果我们想在应用程序关闭时提供任何错误或剩余任务的清理，该怎么办？我们可以使用 asyncio 的信号处理器来完成这个任务。

## 3.6 优雅地关闭

现在，我们已经创建了一个可以处理多个并发连接并正确记录错误、在发生异常时清理的回声服务器。如果我们需要关闭我们的应用程序会发生什么？如果我们能在关闭之前允许所有正在传输的消息完成，那岂不是很好？我们可以通过向应用程序中添加自定义关闭逻辑来实现这一点，这样任何正在进行的任务就有几秒钟的时间来发送它们可能想要发送的消息。虽然这不会是一个适合生产的实现，但我们将学习关于关闭以及取消所有正在运行的异步应用程序任务的概念。

Windows 上的信号

Windows 不支持信号。因此，本节仅适用于基于 Unix 的系统。Windows 使用不同的系统来处理这个问题，在撰写本书时，它不与 Python 兼容。要了解更多关于如何使此代码以跨平台方式工作的信息，请参阅以下 Stack Overflow 上的答案：[` stackoverflow.com/questions/35772001`](https://stackoverflow.com/questions/35772001)。

### 3.6.1 监听信号

信号是类 Unix 操作系统中的一个概念，用于异步通知进程在操作系统级别发生的事件。虽然这听起来非常底层，但你可能熟悉一些信号。例如，一个常见的信号是 SIGINT，代表 *信号中断*。当你按下 CTRL-C 来终止命令行应用程序时，它会触发。在 Python 中，我们通常可以通过捕获 `KeyboardInterrupt` 异常来处理它。另一个常见的信号是 SIGTERM，代表 *信号终止*。当我们运行 `kill` 命令来停止特定进程的执行时，它会触发。

要实现自定义关闭逻辑，我们将在应用程序中为 SIGINT 和 SIGTERM 信号实现监听器。然后，在这些监听器中，我们将实现逻辑，允许我们拥有的任何回声任务有几分钟的时间来完成。

我们如何在应用程序中监听信号？asyncio 事件循环允许我们通过 `add_signal_handler` 方法直接监听任何指定的事件。这与使用 `signal.signal` 函数在信号模块中设置的信号处理程序不同，因为 `add_signal_handler` 可以安全地与事件循环交互。此函数接受我们想要监听的信号以及当我们的应用程序接收到该信号时我们将调用的函数。为了演示这一点，让我们看看如何添加一个取消所有当前运行任务的信号处理程序。asyncio 有一个便利函数，它返回所有正在运行的任务集合，名为 `asyncio.all_tasks`。

列表 3.9 添加信号处理程序以取消所有任务

```
import asyncio, signal
from asyncio import AbstractEventLoop
from typing import Set

from util.delay_functions import delay

def cancel_tasks():
    print('Got a SIGINT!')
    tasks: Set[asyncio.Task] = asyncio.all_tasks()
    print(f'Cancelling {len(tasks)} task(s).')
    [task.cancel() for task in tasks]

async def main():
    loop: AbstractEventLoop = asyncio.get_running_loop()

    loop.add_signal_handler(signal.SIGINT, cancel_tasks)

    await delay(10)

asyncio.run(main())
```

当我们运行这个应用程序时，我们会看到我们的延迟协程立即开始并等待 10 秒。如果我们在这 10 秒内按下 CTRL-C，我们应该会看到打印出 `got` `a` `SIGINT!`，然后是一个取消任务的消息。我们还应该看到从 `asyncio.run(main())` 抛出的 `CancelledError`，因为我们已经取消了那个任务。

### 3.6.2 等待挂起任务完成

在原始问题说明中，我们希望在我们关闭之前给我们的回声服务器回声任务一些时间继续运行。我们做到这一点的办法是将所有回声任务包裹在 `wait_for` 中，然后 `await` 这些包裹的任务。这些任务将在超时后抛出 `TimeoutError`，然后我们可以终止我们的应用程序。

你会注意到我们的关闭处理程序是一个正常的 Python 函数，所以我们不能在其中运行任何 `await` 语句。这对我们来说是个问题，因为我们的解决方案涉及 `await`。一个可能的解决方案是创建一个执行关闭逻辑的协程，然后在我们的关闭处理程序中将其包裹在任务中：

```
async def await_all_tasks():
    tasks = asyncio.all_tasks()
    [await task for task in tasks]

async def main():
    loop = asyncio.get_event_loop()
    loop.add_signal_handler(signal.SIGINT,
                            lambda: asyncio.create_task(await_all_tasks()))
```

这种方法可以工作，但缺点是如果在 `await_all_tasks` 中发生异常，我们将留下一个失败的孤儿任务和一个“异常从未检索”的警告。那么，有没有更好的方法来做这件事呢？

我们可以通过抛出一个自定义异常来停止我们的主协程运行来处理这个问题。然后，当我们运行主协程时，我们可以捕获这个异常并运行任何关闭逻辑。为此，我们需要自己创建一个事件循环而不是使用 `asyncio.run`。这是因为当发生异常时，`asyncio.run` 将取消所有正在运行的任务，这意味着我们无法将我们的回声任务包裹在 `wait_for` 中：

```
class GracefulExit(SystemExit):
    pass

def shutdown():
    raise GracefulExit()

loop = asyncio.get_event_loop()

loop.add_signal_handler(signal.SIGINT, shutdown)

try:
    loop.run_until_complete(main())
except GracefulExit:
    loop.run_until_complete(close_echo_tasks(echo_tasks))
finally:
    loop.close()
```

考虑到这种方法，让我们编写我们的关闭逻辑：

```
async def close_echo_tasks(echo_tasks: List[asyncio.Task]):
    waiters = [asyncio.wait_for(task, 2) for task in echo_tasks]
    for task in waiters:
        try:
            await task
        except asyncio.exceptions.TimeoutError:
            # We expect a timeout error here
            pass
```

在 `close_echo_tasks` 中，我们取一个回声任务列表，并将它们全部包裹在一个 2 秒超时的 `wait_for` 任务中。这意味着任何回声任务都将有 2 秒的时间完成，然后我们取消它们。一旦我们这样做，我们就遍历所有这些包裹的任务并 `await` 它们。我们捕获任何 `TimeoutErrors`，因为我们预计在 2 秒后我们的任务会抛出这个错误。将这些部分综合起来，我们的带关闭逻辑的回声服务器看起来如下所示。

列表 3.10 优雅的关闭

```
import asyncio
from asyncio import AbstractEventLoop
import socket
import logging
import signal
from typing import List

async def echo(connection: socket,
               loop: AbstractEventLoop) -> None:
    try:
        while data := await loop.sock_recv(connection, 1024):
            print('got data!')
            if data == b'boom\r\n':
                raise Exception("Unexpected network error")
            await loop.sock_sendall(connection, data)
    except Exception as ex:
        logging.exception(ex)
    finally:
        connection.close()

echo_tasks = []

async def connection_listener(server_socket, loop):
    while True:
        connection, address = await loop.sock_accept(server_socket)
        connection.setblocking(False)
        print(f"Got a connection from {address}")
        echo_task = asyncio.create_task(echo(connection, loop))
        echo_tasks.append(echo_task)

class GracefulExit(SystemExit):
    pass

def shutdown():
    raise GracefulExit()

async def close_echo_tasks(echo_tasks: List[asyncio.Task]):
    waiters = [asyncio.wait_for(task, 2) for task in echo_tasks]
    for task in waiters:
        try:
            await task
        except asyncio.exceptions.TimeoutError:
            # We expect a timeout error here
            pass

async def main():
    server_socket = socket.socket()
    server_socket.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)

    server_address = ('127.0.0.1', 8000)
    server_socket.setblocking(False)
    server_socket.bind(server_address)
    server_socket.listen()

    for signame in {'SIGINT', 'SIGTERM'}:
        loop.add_signal_handler(getattr(signal, signame), shutdown)
    await connection_listener(server_socket, loop)

loop = asyncio.new_event_loop()

try:
    loop.run_until_complete(main())
except GracefulExit:
    loop.run_until_complete(close_echo_tasks(echo_tasks))
finally:
    loop.close()
```

假设我们至少有一个客户端连接，如果我们使用 CTRL-C 停止这个应用程序，或者向我们的进程发出 `kill` 命令，我们的关闭逻辑将执行。我们会看到应用程序等待 2 秒，在它停止运行之前允许我们的回声任务有时间完成。

有几个原因说明这不是一个值得在生产环境中使用的关闭方式。第一个原因是我们在等待我们的回声任务完成时没有关闭我们的连接监听器。这意味着，当我们关闭时，一个新的连接可能会进来，然后我们就无法添加 2 秒的关闭时间。另一个问题是，在我们的关闭逻辑中，我们等待每个关闭的回声任务，并且只捕获`TimeoutExceptions`。这意味着如果我们的任务抛出了其他类型的异常，我们会捕获那个异常，并且任何可能出现的后续任务中的异常都将被忽略。在第四章中，我们将看到一些 asyncio 方法，用于更优雅地处理一组 awaitables 的失败。

虽然我们的应用程序并不完美，只是一个玩具示例，但我们已经使用 asyncio 构建了一个完全功能的服务器。这个服务器可以同时处理许多用户——所有这些都在一个单独的线程中完成。使用我们之前看到的阻塞方法，我们需要转向多线程来处理多个客户端，这增加了应用程序的复杂性并增加了资源利用率。

## 摘要

在本章中，我们学习了阻塞和非阻塞套接字，并更深入地探讨了 asyncio 事件循环的功能。我们还制作了我们的第一个 asyncio 应用程序，一个高度并发的回声服务器。我们检查了如何在任务中处理错误，并在我们的应用程序中添加自定义关闭逻辑。

+   我们已经学习了如何使用阻塞套接字创建简单的应用程序。阻塞套接字在等待数据时会停止整个线程。这阻止了我们实现并发，因为我们一次只能从一位客户端获取数据。

+   我们已经学习了如何使用非阻塞套接字构建应用程序。这些套接字总是会立即返回，要么是因为我们有数据，要么是因为一个异常表明我们没有数据。这些套接字使我们能够实现并发，因为它们的方 法永远不会阻塞并立即返回。

+   我们已经学习了如何使用 selectors 模块以高效的方式监听套接字上的事件。这个库允许我们注册我们想要跟踪的套接字，并且会告诉我们当非阻塞套接字准备好数据时。

+   如果我们将 select 放入一个无限循环中，我们就复制了 asyncio 事件循环的核心功能。我们注册了我们感兴趣的套接字，并且无限循环，一旦套接字有数据可供操作，就运行任何我们想要的代码。

+   我们学习了如何使用 asyncio 的事件循环方法来构建使用非阻塞套接字的应用程序。这些方法接收一个套接字并返回一个协程，然后我们可以将其用于`await`表达式。这将挂起我们的父协程，直到套接字有数据。在底层，这是使用 selectors 库。

+   我们已经看到了如何使用任务来实现基于 asyncio 的回声服务器在多个客户端同时发送和接收数据时的并发性。我们还检查了如何处理这些任务中的错误。

+   我们已经学会了如何为 asyncio 应用程序添加自定义的关闭逻辑。在我们的例子中，我们决定当我们的服务器关闭时，我们会给它几秒钟的时间，让任何剩余的客户完成数据发送。利用这个知识，我们可以在应用程序关闭时添加任何需要的逻辑。
