# 13 管理子进程

本章涵盖了

+   异步运行多个子进程

+   处理子进程的标准输出

+   使用标准输入与子进程通信

+   避免子进程的死锁和其他陷阱

许多应用程序可能永远不会需要离开 Python 的世界。我们将从其他 Python 库和模块中调用代码，或者使用多进程或多线程来并发运行 Python 代码。然而，我们想要与之交互的并不都是用 Python 编写的。我们可能已经有一个用 C++、Go、Rust 或其他语言编写的应用程序，这些语言提供了更好的运行时特性，或者它已经存在，我们无需重新实现就可以使用。我们可能还希望使用操作系统提供的命令行工具，例如 GREP 用于搜索大文件，cURL 用于发送 HTTP 请求，或者我们拥有的任何数量的应用程序。

在标准 Python 中，我们可以使用 subprocess 模块在不同的进程中运行不同的应用程序。像大多数其他 Python 模块一样，标准的 subprocess API 是阻塞的，这使得它在没有多线程或多进程的情况下与 asyncio 不兼容。asyncio 提供了一个基于 subprocess 模块的模块，用于使用协程异步创建和管理子进程。

在本章中，我们将通过运行用不同语言编写的应用程序来学习使用 asyncio 创建和管理子进程的基础知识。我们还将学习如何处理输入和输出，读取标准输出，以及从我们的应用程序向我们的子进程发送输入。

## 13.1 创建子进程

假设你想扩展现有 Python Web API 的功能。你组织内的另一个团队已经为他们的批量处理机制构建了你想要的功能的命令行应用程序，但有一个主要问题，即该应用程序是用 Rust 编写的。鉴于应用程序已经存在，你不想通过在 Python 中重新实现它来重新发明轮子。我们还有没有其他方法可以在现有的 Python API 中使用这个应用程序的功能？

由于这个应用程序具有命令行界面，我们可以使用子进程来重用这个应用程序。我们将通过其命令行界面调用应用程序，并在单独的子进程中运行它。然后我们可以读取应用程序的结果，并在需要时将其用于我们现有的 API 中，从而避免重新实现应用程序的麻烦。

那么，我们如何创建一个子进程并执行它呢？`asyncio`库提供了两个现成的协程函数来创建子进程：`asyncio.create_subprocess_shell` 和 `asyncio.create_subprocess_exec`。这些协程函数中的每一个都返回一个 `Process` 实例，该实例具有让我们等待进程完成和终止进程的方法，以及其他一些方法。为什么有两个协程来完成看似相同的工作？我们何时会想要使用其中一个而不是另一个？`create_subprocess_shell` 协程函数在系统上安装的 shell（如 `zsh` 或 `bash`）内部创建一个子进程。一般来说，除非你需要使用 shell 的功能，否则你会想要使用 `create_subprocess_exec`。使用 shell 可能会有一些陷阱，比如不同的机器可能安装了不同的 shell，或者同一个 shell 的配置可能不同。这可能会使得很难保证你的应用程序在不同的机器上表现一致。

要了解如何创建子进程的基本知识，让我们编写一个 `asyncio` 应用程序来运行一个简单的命令行程序。我们将从 `ls` 程序开始，该程序列出当前目录的内容以进行测试，尽管在现实世界中我们不太可能这样做。如果你在 Windows 机器上运行，请将 `ls -l` 替换为 `cmd /c dir`。

列表 13.1 在子进程中运行简单命令

```
import asyncio
from asyncio.subprocess import Process

async def main():
    process: Process = await asyncio.create_subprocess_exec('ls', '-l')
    print(f'Process pid is: {process.pid}')
    status_code = await process.wait()
    print(f'Status code: {status_code}')

asyncio.run(main())
```

在前面的列表中，我们使用 `create_subprocess_exec` 创建了一个 `Process` 实例来运行 `ls` 命令。我们还可以通过添加其他参数来指定传递给程序的参数。这里我们传递了 `-l`，这会在目录中创建文件的创建者周围添加一些额外的信息。一旦我们创建了进程，我们就打印出进程 ID，然后调用 `wait` 协程。这个协程将等待进程完成，一旦完成，它将返回子进程的状态码；在这种情况下应该是零。默认情况下，子进程的标准输出将被管道传输到我们自己的应用程序的标准输出，所以当你运行这个程序时，你应该会看到以下类似的内容，具体取决于你的目录内容：

```
Process pid is: 54438
total 8
drwxr-xr-x   4 matthewfowler  staff  128 Dec 23 15:20 .
drwxr-xr-x  25 matthewfowler  staff  800 Dec 23 14:52 ..
-rw-r--r--   1 matthewfowler  staff    0 Dec 23 14:52 __init__.py
-rw-r--r--   1 matthewfowler  staff  293 Dec 23 15:20 basics.py
Status code: 0
```

注意，`wait` 协程将阻塞直到应用程序终止，而且没有任何保证关于进程将花费多长时间终止，更不用说是否真的会终止。如果你担心一个失控的进程，你需要使用 `asyncio.wait_for` 引入超时。然而，这里有一个注意事项。回想一下，如果超时，`wait_for` 将终止它正在运行的协程。你可能认为这将终止进程，但实际上它不会。它只终止等待进程完成的任务，而不是底层进程。

我们需要一个更好的方法来在超时时关闭进程。幸运的是，`Process`有两个方法可以帮助我们在这个情况下：`terminate`和`kill`。`terminate`方法会向子进程发送`SIGTERM`信号，而`kill`会发送`SIGKILL`信号。请注意，这两个方法都不是协程，并且是非阻塞的。它们只是发送信号。如果你想在终止子进程后尝试获取返回代码，或者你想等待任何清理，你需要再次调用`wait`。

让我们测试一下使用`sleep`命令行应用程序（对于 Windows 用户，将`'sleep',` `'3'`替换为更复杂的`'cmd',` `'start',` `'/wait',` `'timeout',` `'3'`）终止长时间运行的应用程序。我们将创建一个睡眠几秒钟的子进程，并尝试在它有机会完成之前终止它。

列表 13.2 终止子进程

```
import asyncio
from asyncio.subprocess import Process

async def main():
    process: Process = await asyncio.create_subprocess_exec('sleep', '3')
    print(f'Process pid is: {process.pid}')
    try:
        status_code = await asyncio.wait_for(process.wait(), timeout=1.0)
        print(status_code)
    except asyncio.TimeoutError:
        print('Timed out waiting to finish, terminating...')
        process.terminate()
        status_code = await process.wait()
        print(status_code)

asyncio.run(main())
```

在前面的列表中，我们创建了一个需要 3 秒钟才能完成的子进程，但用`wait_for`包装了它，并设置了 1 秒的超时。1 秒后，`wait_for`将抛出`TimeoutError`，在`except`块中我们将终止进程并等待它完成，打印出其状态码。这应该会给出类似于以下输出：

```
Process pid is: 54709
Timed out waiting to finish, terminating...
-15
```

在编写自己的代码时需要注意的一点是，`except`块中的`wait`仍然有可能花费很长时间，如果你对此有顾虑，你可能需要将其包装在`wait_for`中。

### 13.1.1 控制标准输出

在前面的例子中，我们的子进程的标准输出直接流向了应用程序的标准输出。如果我们不希望这种行为呢？也许我们想在输出上做额外的处理，或者也许输出并不重要，我们可以安全地忽略它。`create_subprocess_exec`协程有一个`stdout`参数，允许我们指定标准输出应该去哪里。这个参数接受一个`enum`，允许我们指定是否要将子进程的输出重定向到我们自己的标准输出，将其管道传输到`StreamReader`，或者通过将其重定向到`/dev/null`完全忽略它。

假设我们计划并发运行多个子进程并回显它们的输出。我们想知道哪个子进程生成了输出以避免混淆。为了使输出更容易阅读，我们将在将其写入应用程序的标准输出之前添加一些关于哪个子进程生成了输出的额外数据。我们将在打印之前将生成输出的命令添加到前面。

要做到这一点，我们首先需要将`stdout`参数设置为`asyncio .subprocess.PIPE`。这告诉子进程创建一个新的`StreamReader`实例，我们可以使用它来读取进程的输出。然后我们可以通过`Proccess.stdout`字段访问这个流读取器。让我们用我们的`ls` `-la`命令试一试。

列表 13.3 使用标准输出流读取器

```
import asyncio
from asyncio import StreamReader
from asyncio.subprocess import Process

async def write_output(prefix: str, stdout: StreamReader):
    while line := await stdout.readline():
        print(f'[{prefix}]: {line.rstrip().decode()}')

async def main():
    program = ['ls', '-la']
    process: Process = await asyncio.create_subprocess_exec(*program,
                                                            stdout=asyncio
                                                            .subprocess.PIPE)
    print(f'Process pid is: {process.pid}')
    stdout_task = asyncio.create_task(write_output(' '.join(program), process.stdout))

    return_code, _ = await asyncio.gather(process.wait(), stdout_task)
    print(f'Process returned: {return_code}')

asyncio.run(main())
```

在之前的列表中，我们首先创建了一个协程 `write_output`，它逐行将前缀添加到流读取器的输出。然后，在我们的主协程中，我们创建了一个子进程，指定我们想要管道 `stdout`。我们还创建了一个任务来运行 `write_output`，传入进程的标准输出流读取器，并与 `wait` 并发运行。当运行这个时，你会看到输出前添加了以下命令：

```
Process pid is: 56925
[ls -la]: total 32
[ls -la]: drwxr-xr-x   7 matthewfowler  staff  224 Dec 23 09:07 .
[ls -la]: drwxr-xr-x  25 matthewfowler  staff  800 Dec 23 14:52 ..
[ls -la]: -rw-r--r--   1 matthewfowler  staff    0 Dec 23 14:52 __init__.py
Process returned: 0
```

使用管道处理的一个关键方面，以及处理子进程的输入和输出，是它们容易发生死锁。如果我们的子进程生成大量输出，而我们没有正确地消耗它，`wait` 协程尤其容易受到这种影响。为了演示这一点，让我们通过生成一个将大量数据写入标准输出并一次性刷新的 Python 应用程序来查看一个简单的示例。

列表 13.4 生成大量输出

```
import sys

[sys.stdout.buffer.write(b'Hello there!!\n') for _ in range(1000000)]

sys.stdout.flush()
```

之前的列表将 `Hello` `there!!` 写入标准输出缓冲区 1,000,000 次，并一次性刷新它。让我们看看如果我们使用管道与这个应用程序，但不消耗数据会发生什么。

列表 13.5 管道导致的死锁

```
import asyncio
from asyncio.subprocess import Process

async def main():
    program = ['python3', 'listing_13_4.py']
    process: Process = await asyncio.create_subprocess_exec(*program,
                                                            stdout=asyncio
                                                            .subprocess.PIPE)
    print(f'Process pid is: {process.pid}')

    return_code = await process.wait()
    print(f'Process returned: {return_code}')

asyncio.run(main())
```

如果你运行前面的列表，你会看到打印出进程 `pid`，然后就没有更多内容了。应用程序将永远挂起，你需要强制终止它。如果你的系统没有发生这种情况，只需增加输出应用程序中输出数据的次数，你最终会遇到这个问题。

我们的应用程序看起来很简单，那么为什么我们会遇到这个死锁呢？问题在于流读取器的缓冲区是如何工作的。当流读取器的缓冲区填满时，任何更多的写入调用都会阻塞，直到缓冲区中有更多空间。当我们的流读取器缓冲区因为缓冲区已满而阻塞时，我们的进程仍在尝试将大量输出写入流读取器。这使得我们的进程依赖于流读取器变得未阻塞，但流读取器永远不会变得未阻塞，因为我们从未释放缓冲区中的任何空间。这是一个循环依赖，因此是一个死锁。

之前，我们通过在等待进程完成的同时从标准输出流读取器并发读取来完全避免这个问题。这意味着即使缓冲区满了，我们也会将其排空，这样进程就不会无限期地等待写入更多数据。在处理管道时，你需要小心处理流数据，以免遇到死锁。

你也可以通过避免使用 `wait` 协程来解决这个问题。此外，`Process` 类还有一个名为 `communicate` 的协程方法，它可以完全避免死锁。这个协程会阻塞，直到子进程完成，并并发地消耗标准输出和标准错误，一旦应用程序完成，就返回完整的输出。让我们修改之前的示例，使用 `communicate` 来解决这个问题。

列表 13.6 使用 communicate

```
import asyncio
from asyncio.subprocess import Process

async def main():
    program = ['python3', 'listing_13_4.py']
    process: Process = await asyncio.create_subprocess_exec(*program,
                                                            stdout=asyncio
                                                            .subprocess.PIPE)
    print(f'Process pid is: {process.pid}')

    stdout, stderr = await process.communicate()
    print(stdout)
    print(stderr)
    print(f'Process returned: {process.returncode}')

asyncio.run(main())
```

当你运行前面的列表时，你会看到所有应用程序的输出一次性打印到控制台（并且打印一次 `None`，因为我们没有写入任何内容到标准输出）。内部，`communicate` 创建了一些任务，这些任务会不断地从标准输出和标准错误读取输出到内部缓冲区，从而避免了任何死锁问题。虽然我们避免了潜在的死锁，但我们有一个严重的缺点，那就是我们无法交互式地处理标准输出的输出。如果你处于需要响应应用程序输出的情况（可能需要在你遇到某些消息时终止，或者启动另一个任务），你需要使用 `wait`，但要注意适当地从你的流读取器读取输出，以避免死锁。

另一个缺点是 `communicate` 会将标准输出和标准输入的所有数据缓冲在内存中。如果你正在处理一个可能会产生大量数据的子进程，你可能会面临内存不足的风险。我们将在下一节中看到如何解决这些缺点。

### 13.1.2 并发运行子进程

现在我们已经了解了创建、终止和从子进程中读取输出的基础知识，我们可以将这些知识添加到我们的现有知识中，以并发运行多个应用程序。让我们想象一下，我们需要加密内存中存储的多个文本片段，出于安全考虑，我们希望使用 Twofish 加密算法。这个算法不被 `hashlib` 模块支持，因此我们需要一个替代方案。我们可以使用 `gpg`（代表 GNU Privacy Guard，它是 PGP [相当好的隐私] 的免费软件替代品）命令行应用程序。您可以从 [`gnupg.org/download/`](https://gnupg.org/download/) 下载 gpg。

首先，让我们定义我们将要使用的加密命令。我们可以通过定义一个密码并使用命令行参数设置一个算法来使用 gpg。然后，只需要将文本回显到应用程序即可。例如，为了加密文本“encrypt this!”，我们可以运行以下命令：

```
echo 'encrypt this!' | gpg -c --batch --passphrase 3ncryptm3 --cipher-algo TWOFISH
```

这应该在标准输出产生加密输出，类似于以下内容：

```
?
Q+??/??*??C??H`??`)R??u??7þ_{f{R;n?FE .?b5??(?i??????o\k?b<????`% 
```

这将在我们的命令行中工作，但如果我们在使用 `create_subprocess_exec`，则不会工作，因为我们不会有 `|` 管道操作符可用（如果你确实需要管道，`create_subprocess_shell` 将会工作）。那么我们如何传递我们想要加密的文本呢？除了允许我们将标准输出和标准错误管道化外，`communicate` 和 `wait` 还允许我们将标准输入管道化。`communicate` 协程还允许我们在启动应用程序时指定输入字节。如果我们创建进程时已经管道化了标准输入，这些字节将被发送到应用程序。这对我们来说将非常合适；我们只需通过 `communicate` 协程传递我们想要加密的字符串即可。

让我们通过生成随机文本并对其进行并发加密来尝试一下。我们将创建一个包含 100 个随机文本字符串的列表，每个字符串有 1,000 个字符，并对它们中的每一个进行并发运行`gpg`。

列表 13.7 并发加密文本

```
import asyncio
import random
import string
import time
from asyncio.subprocess import Process

async def encrypt(text: str) -> bytes:
    program = ['gpg', '-c', '--batch', '--passphrase', '3ncryptm3',
        '--cipher-algo', 'TWOFISH']

    process: Process = await asyncio.create_subprocess_exec(*program,
                                                            stdout=asyncio
                                                            .subprocess.PIPE,
                                                            stdin=asyncio
                                                            .subprocess.PIPE)
    stdout, stderr = await process.communicate(text.encode())
    return stdout

async def main():
    text_list = [''.join(random.choice(string.ascii_letters) for _ in range(1000)) for _ in range(100)]

    s = time.time()
    tasks = [asyncio.create_task(encrypt(text)) for text in text_list]
    encrypted_text = await asyncio.gather(*tasks)
    e = time.time()

    print(f'Total time: {e - s}')
    print(encrypted_text)

asyncio.run(main())
```

在前面的列表中，我们定义了一个名为`encrypt`的协程，它创建一个 gpg 进程，并通过`communicate`发送我们想要加密的文本。为了简单起见，我们只返回标准输出结果，并不进行任何错误处理；在实际应用中你可能会希望这里更健壮。然后，在我们的主协程中，我们创建一个随机文本列表并为每篇文本创建一个`encrypt`任务。然后我们使用`gather`并发运行它们，并打印出总运行时间和加密的文本位数。你可以通过在`asyncio.create_task`前放置`await`并移除`gather`来比较并发运行时间和同步运行时间，你应该会看到合理的加速。

在这个列表中，我们只有 100 篇文本。如果我们有数千篇甚至更多呢？我们当前的代码会处理 100 篇文本并尝试并发加密它们；这意味着我们同时创建 100 个进程。这提出了一个挑战，因为我们的机器资源有限，一个进程可能会消耗大量内存。此外，启动数百或数千个进程会创建非平凡的上下文切换开销。

在我们的情况下，由于 gpg 依赖于共享状态来加密数据，所以我们遇到了另一个问题。如果你将列表 13.7 中的代码中的文本数量增加到数千，你可能会开始看到以下内容打印到标准错误：

```
gpg: waiting for lock on `/Users/matthewfowler/.gnupg/random_seed'...
```

因此，我们不仅创建了许多进程以及与之相关的所有开销，而且还创建了实际上被 gpg 需要的共享状态所阻塞的进程。那么我们如何限制运行进程的数量以规避这个问题呢？这是一个当信号量派上用场时的完美例子。由于我们的工作是 CPU 密集型的，添加一个信号量来限制进程数量到我们可用的 CPU 核心数是有意义的。让我们通过使用限制在我们系统 CPU 核心数上的信号量来加密 1,000 篇文本，看看这能否提高我们的性能。

列表 13.8 使用信号量的子进程

```
import asyncio
import random
import string
import time
import os
from asyncio import Semaphore
from asyncio.subprocess import Process

async def encrypt(sem: Semaphore, text: str) -> bytes:
    program = ['gpg', '-c', '--batch', '--passphrase', '3ncryptm3', '--cipher-algo', 'TWOFISH']

    async with sem:
        process: Process = await asyncio.create_subprocess_exec(*program,
                                                                stdout=asyncio
                                                                .subprocess.PIPE,
                                                                stdin=asyncio
                                                                .subprocess.PIPE)
        stdout, stderr = await process.communicate(text.encode())
        return stdout

async def main():
    text_list = [''.join(random.choice(string.ascii_letters) for _ in range(1000)) for _ in range(1000)]
    semaphore = Semaphore(os.cpu_count())
    s = time.time()
    tasks = [asyncio.create_task(encrypt(semaphore, text)) for text in text_list]
    encrypted_text = await asyncio.gather(*tasks)
    e = time.time()

    print(f'Total time: {e - s}')

asyncio.run(main())
```

将此与具有无界子进程集的 1,000 篇文本的运行时间进行比较，你应该会看到一些性能提升，同时内存使用量也会减少。你可能会认为这与我们在第六章中看到的`ProcessPoolExecutor`的最大工作者概念类似，而且你是对的。内部，`ProcessPoolExecutor`使用信号量来管理同时运行多少个进程。

我们现在已经看到了创建、终止和并发运行多个子进程的基本知识。接下来，我们将探讨如何以更交互式的方式与子进程进行通信。

## 13.2 与子进程通信

到目前为止，我们一直在使用单向、非交互式通信与进程进行通信。但如果我们正在处理可能需要用户输入的应用程序怎么办？例如，我们可能被要求输入密码短语、用户名或其他多种输入。

在我们知道我们只需要处理一条输入的情况下，使用 `communicate` 是理想的。我们之前使用 gpg 发送要加密的文本时看到了这一点，但现在让我们尝试当子进程明确请求输入时。我们首先创建一个简单的 Python 程序来请求用户名并将其回显到标准输出。

列表 13.9 回显用户输入

```
username = input('Please enter a username: ')
print(f'Your username is {username}')
```

现在，我们可以使用 `communicate` 来输入用户名。

列表 13.10 使用 communicate 与标准输入

```
import asyncio
from asyncio.subprocess import Process

async def main():
    program = ['python3', 'listing_13_9.py']
    process: Process = await asyncio.create_subprocess_exec(*program,
                                                            stdout=asyncio
                                                            .subprocess.PIPE,
                                                            stdin=asyncio
                                                            .subprocess.PIPE)

    stdout, stderr = await process.communicate(b'Zoot')
    print(stdout)
    print(stderr)

asyncio.run(main())
```

当我们运行此代码时，我们将在控制台看到打印出 `b'Please` `enter` `a` `username:` `Your` `username` `is` `Zoot\n'`，因为我们的应用程序在第一次用户输入后立即终止。如果我们有一个更交互式的应用程序，这将不起作用。例如，考虑这个应用程序，它反复请求用户输入并回显输入，直到用户输入 `quit`。

列表 13.11 一个回显应用程序

```
user_input = ''

while user_input != 'quit':
    user_input = input('Enter text to echo: ')
    print(user_input)
```

由于 `communicate` 等待进程终止，我们需要使用 `wait` 并并发处理标准输出和标准输入。`Process` 类在 `stdin` 字段中公开 `StreamWriter`，我们可以在将标准输入设置为 `PIPE` 时使用它。我们可以与此标准输出 `StreamReader` 并发使用来处理这些类型的应用程序。让我们通过以下列表看看如何做到这一点，我们将创建一个应用程序向我们的子进程写入一些文本。

列表 13.12 使用回显应用程序与子进程

```
import asyncio
from asyncio import StreamWriter, StreamReader
from asyncio.subprocess import Process

async def consume_and_send(text_list, stdout: StreamReader, stdin: StreamWriter):
    for text in text_list:
        line = await stdout.read(2048)
        print(line)
        stdin.write(text.encode())
        await stdin.drain()

async def main():
    program = ['python3', 'listing_13_11.py']
    process: Process = await asyncio.create_subprocess_exec(*program,
                                                            stdout=asyncio
                                                            .subprocess.PIPE,
                                                            stdin=asyncio
                                                            .subprocess.PIPE)

    text_input = ['one\n', 'two\n', 'three\n', 'four\n', 'quit\n']

    await asyncio.gather(consume_and_send(text_input, process.stdout, process.stdin), process.wait())

asyncio.run(main())
```

在前面的列表中，我们定义了一个 `consume_and_send` 协程，它读取标准输出，直到我们收到用户指定输入的预期消息。一旦我们收到这个消息，我们就将数据转储到我们自己的应用程序的标准输出，并将 `'text_list'` 中的字符串写入标准输入。我们重复此操作，直到将所有数据发送到我们的子进程。当我们运行这个程序时，我们应该看到所有的输出都发送到了我们的子进程，并且得到了适当的回显：

```
b'Enter text to echo: '
b'one\nEnter text to echo: '
b'two\nEnter text to echo: '
b'three\nEnter text to echo: '
b'four\nEnter text to echo: '
```

我们目前正在运行的应用程序有产生确定性输出并在确定性点停止以请求输入的便利。这使得管理标准输出和标准输入相对简单。如果我们正在子进程中运行的应用程序有时才请求输入或可能在请求输入之前写入大量数据怎么办？让我们将我们的示例回显程序调整为更复杂一些。我们将使其随机回显用户输入 1 到 10 次，并在每次回显之间 `sleep` 半秒。

列表 13.13 一个更复杂的回显应用程序

```
from random import randrange
import time

user_input = ''

while user_input != 'quit':
    user_input = input('Enter text to echo: ')
    for i in range(randrange(10)):
        time.sleep(.5)
        print(user_input)
```

如果我们以与列表 13.12 类似的方式将此应用程序作为子进程运行，它将工作，因为我们仍然具有确定性，我们最终会以已知文本请求输入。然而，使用这种方法的一个缺点是我们的从标准输出读取和写入标准输入的代码紧密耦合。这加上我们输入/输出逻辑的日益复杂，可能会使代码难以理解和维护。

我们可以通过解耦读取标准输出与写入标准输入的数据，从而分离读取标准输出和写入标准输入的职责。我们将创建一个协程来读取标准输出，并创建另一个协程来将文本写入标准输入。我们的标准输出读取协程在接收到预期的输入提示后，将设置一个事件。我们的标准输入写入协程将等待该事件被设置，一旦设置，它将写入指定的文本。然后我们将这两个协程通过`gather`并发运行。

列表 13.14 解耦输出读取与输入写入

```
import asyncio
from asyncio import StreamWriter, StreamReader, Event
from asyncio.subprocess import Process

async def output_consumer(input_ready_event: Event, stdout: StreamReader):
    while (data := await stdout.read(1024)) != b'':
        print(data)
        if data.decode().endswith("Enter text to echo: "):
            input_ready_event.set()
async def input_writer(text_data, input_ready_event: Event, stdin: StreamWriter):
    for text in text_data:
        await input_ready_event.wait()
        stdin.write(text.encode())
        await stdin.drain()
        input_ready_event.clear()

async def main():
    program = ['python3', 'interactive_echo_random.py']
    process: Process = await asyncio.create_subprocess_exec(*program,
                                                            stdout=asyncio
                                                            .subprocess.PIPE,
                                                            stdin=asyncio
                                                            .subprocess.PIPE)

    input_ready_event = asyncio.Event()

    text_input = ['one\n', 'two\n', 'three\n', 'four\n', 'quit\n']

    await asyncio.gather(output_consumer(input_ready_event, process.stdout),
                         input_writer(text_input, input_ready_event,
                         process.stdin),
                         process.wait())

asyncio.run(main())
```

在前面的列表中，我们首先定义了一个`output_consumer`协程函数。这个函数接收一个`input_ready`事件以及一个将引用标准输出的`StreamReader`，并从标准输出读取，直到我们遇到文本`Enter` `text` `to` `echo:`。一旦我们看到这个文本，我们就知道我们的子进程的标准输入已经准备好接受输入，因此我们设置`input_ready`事件。

我们的`input_writer`协程函数遍历我们的输入列表，并等待我们的事件，直到标准输入准备好。一旦标准输入准备好，我们写入我们的输入并清除事件，这样在`for`循环的下一个迭代中，我们将阻塞，直到标准输入再次准备好。通过这种实现，我们现在有两个协程函数，每个函数都有一个明确的职责：一个用于写入标准输入，一个用于读取标准输出，这增加了我们代码的可读性和可维护性。

## 摘要

+   我们可以使用`asyncio`的子进程模块通过`create_subprocess_shell`和`create_subprocess_exec`异步启动子进程。尽可能使用`create_subprocess_exec`，因为它确保了跨机器的一致行为。

+   默认情况下，子进程的输出将流向我们自己的应用程序的标准输出。如果我们需要读取和交互标准输入和标准输出，我们需要将它们配置为通过管道连接到`StreamReader`和`StreamWriter`实例。

+   当我们管道标准输出或标准错误时，我们需要小心消费输出。如果我们不这样做，我们可能会使我们的应用程序陷入死锁。

+   当我们同时运行大量子进程时，信号量可以合理地避免滥用系统资源和不必要的竞争。

+   我们可以使用`communicate`协程方法向子进程的标准输入发送输入。
