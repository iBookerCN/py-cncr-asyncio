# 2 asyncio 基础知识

本章涵盖

+   `async` `await` 语法和协程的基本知识

+   使用任务并行运行协程

+   取消任务

+   手动创建事件循环

+   测量协程的执行时间

+   在运行协程时保持警惕，注意可能出现的问题

第一章深入探讨了并发，探讨了如何通过进程和线程实现并发。我们还探讨了如何利用非阻塞 I/O 和事件循环仅使用一个线程来实现并发。在本章中，我们将介绍如何使用 asyncio 编写使用单线程并发模型的程序的基础。使用本章中的技术，您将能够将长时间运行的操作，如 Web 请求、数据库查询和网络连接，同时执行。

我们将更深入地了解协程结构以及如何使用`async` `await`语法来定义和运行协程。我们还将检查如何通过使用任务来并行运行协程，并检查通过创建可重用计时器从并行运行中获得的节省的时间。最后，我们将探讨软件工程师在使用 asyncio 时可能犯的常见错误，以及如何使用调试模式来发现这些问题。

## 2.1 介绍协程

将协程想象成普通的 Python 函数，但它拥有一个超级能力，即当它遇到可能需要较长时间完成的操作时可以暂停其执行。当长时间运行的操作完成时，我们可以“唤醒”暂停的协程并完成该协程中任何其他代码的执行。当暂停的协程等待其暂停的操作完成时，我们可以运行其他代码。这种在等待时运行其他代码的能力为我们提供了并发性。我们还可以并行运行多个耗时操作，这可以为我们的应用程序带来显著的性能提升。

要创建和暂停协程，我们需要学习如何使用 Python 的`async`和`await`关键字。`async`关键字将允许我们定义协程；`await`关键字将允许我们在遇到可能需要较长时间完成的操作时暂停我们的协程。

我应该使用哪个 Python 版本？

本书中的代码假设您正在使用编写时的最新 Python 版本，即 Python 3.10。使用早于此版本的代码可能缺少某些 API 方法，可能功能不同，或者可能存在错误。

### 2.1.1 使用`async`关键字创建协程

创建协程很简单，与创建普通 Python 函数没有太大区别。唯一的区别是，我们不是使用`def`关键字，而是使用`async` `def`。`async`关键字将函数标记为协程而不是普通 Python 函数。

列表 2.1 使用`async`关键字

```
async def my_coroutine() -> None
    print(‘Hello world!’)
```

前面的列表中的协程目前什么也没做，只是打印“Hello world！”也值得注意，这个协程不执行任何长时间运行的操作；它只是打印我们的消息并返回。这意味着，当我们把协程放在事件循环上时，它将立即执行，因为我们没有阻塞 I/O，而且还没有任何操作暂停执行。

这种语法很简单，但我们正在创建与普通 Python 函数非常不同的东西。为了说明这一点，让我们创建一个函数，它将一个整数加一，以及一个执行相同操作的协程，并比较调用每个的结果。我们还将使用 `type` 便利函数来查看调用协程返回的类型与调用我们的正常函数返回的类型进行比较。

列表 2.2 比较协程与普通函数

```
async def coroutine_add_one(number: int) -> int:
    return number + 1

def add_one(number: int) -> int:
    return number + 1

function_result = add_one(1)
coroutine_result = coroutine_add_one(1)

print(f'Function result is {function_result} and the type is {type(function_result)}')
print(f'Coroutine result is {coroutine_result} and the type is {type(coroutine_result)}')
```

当我们运行此代码时，我们将看到以下输出：

```
Method result is 2 and the type is <class 'int'>
Coroutine result is <coroutine object coroutine_add_one at 0x1071d6040> and the type is <class 'coroutine'>
```

注意，当我们调用我们的正常 `add_one` 函数时，它立即执行并返回我们预期的结果，即另一个整数。然而，当我们调用 `coroutine_add_one` 时，我们根本不会执行协程中的代码。我们得到的是一个 *协程对象*。

这是一个重要的观点，因为当我们直接调用协程时，协程不会执行。相反，我们创建了一个协程对象，稍后可以运行。要运行一个协程，我们需要显式地在事件循环上运行它。那么我们如何创建事件循环并运行我们的协程呢？

在 Python 3.7 之前的版本中，如果我们没有创建一个事件循环，我们必须创建一个。然而，asyncio 库添加了几个抽象事件循环管理的函数。有一个便利函数 `asyncio.run`，我们可以用它来运行我们的协程。以下是一个示例。

列表 2.3 运行一个协程

```
import asyncio

async def coroutine_add_one(number: int) -> int:
    return number + 1

result = asyncio.run(coroutine_add_one(1))

print(result)
```

运行列表 2.3 将打印出“2，”正如我们预期的那样，用于返回下一个整数。我们已经正确地将协程放在事件循环上，并且已经执行了它！

在这个场景中，`asyncio.run` 做了几件重要的事情。首先，它创建了一个全新的事件。一旦成功创建，它就会运行我们传递给它的任何协程，直到它完成，并返回结果。此函数还会清理主协程完成后可能留下的任何东西。一旦一切完成，它就会关闭并关闭事件循环。

`asyncio.run` 最重要的一点可能是，它打算成为我们创建的 asyncio 应用程序的主要入口点。它只执行一个协程，而这个协程应该启动我们应用程序的所有其他方面。随着我们进一步学习，我们将使用此函数作为几乎所有应用程序的入口点。`asyncio.run` 执行的协程将创建并运行其他协程，这将使我们能够利用 asyncio 的并发特性。

### 2.1.2 使用 await 关键字暂停执行

我们在列表 2.3 中看到的示例不需要是协程，因为它只执行了非阻塞的 Python 代码。asyncio 的真正好处是能够在长时间运行的操作期间暂停执行，让事件循环运行其他任务。为了暂停执行，我们使用 `await` 关键字。`await` 关键字通常后跟对协程的调用（更具体地说，是一个称为 *awaitable* 的对象，它不总是协程；我们将在本章后面了解更多关于 awaitable 的内容）。

使用 `await` 关键字会导致其后的协程运行，与直接调用协程不同，后者会产生一个协程对象。`await` 表达式还会暂停包含它的协程，直到我们等待的协程完成并返回结果。当我们等待的协程完成时，我们将能够访问它返回的结果，并且包含的协程将“醒来”以处理该结果。

我们可以通过在协程调用前放置 `await` 关键字来使用 `await` 关键字。扩展我们之前的程序，我们可以编写一个程序，在其中我们调用“main”异步函数内的 `add_one` 函数并获取结果。

列表 2.4 使用 await 等待协程的结果

```
import asyncio

async def add_one(number: int) -> int:
    return number + 1

async def main() -> None:
    one_plus_one = await add_one(1)    ❶
    two_plus_one = await add_one(2)    ❷
    print(one_plus_one)
    print(two_plus_one)

asyncio.run(main())
```

❶ 暂停，等待 add_one(1) 的结果。

❷ 暂停，等待 add_one(2) 的结果。

在列表 2.4 中，我们暂停执行两次。我们首先 `await` 对 `add_one(1)` 的调用。一旦我们有了结果，主函数将“暂停”，我们将 `add_one(1)` 的返回值分配给变量 `one_plus_one`，在这种情况下将是 2。然后我们对 `add_one(2)` 做同样的操作，然后打印结果。我们可以可视化应用程序的执行流程，如图 2.1 所示。图中的每个块代表在任何给定时刻一个或多个代码行正在发生的事情。

![02-01](img/02-01.png)

图 2.1 当我们遇到 await 表达式时，我们会暂停父协程并运行 await 表达式中的协程。一旦它完成，我们将恢复父协程并分配返回值。

目前为止，这段代码与正常、顺序代码的操作没有不同。实际上，我们正在模拟一个正常的调用栈。接下来，让我们看看一个简单的例子，说明如何在等待时通过引入一个模拟的 sleep 操作来运行其他代码。

## 2.2 使用 sleep 引入长时间运行的协程

我们之前的例子没有使用任何慢速操作，它们被用来帮助我们学习协程的基本语法。为了完全看到好处并展示我们如何同时运行多个事件，我们需要引入一些长时间运行的操作。我们不会立即进行网络 API 或数据库查询，因为它们在所需时间上是不确定的，我们将通过指定我们想要等待多长时间来模拟长时间运行的操作。我们将使用 `asyncio.sleep` 函数来完成此操作。

我们可以使用 `asyncio.sleep` 使一个协程“睡眠”给定的时间数。这将暂停我们的协程，持续给定的时间，模拟如果有一个长时间运行的数据库或 Web API 调用会发生的情况。

`asyncio.sleep` 本身就是一个协程，因此我们必须使用 `await` 关键字来使用它。如果我们只调用它本身，我们将得到一个协程对象。由于 `asyncio.sleep` 是一个协程，这意味着当一个协程等待它时，其他代码将能够运行。

让我们检查一个简单的示例，如以下列表所示，该示例睡眠 1 秒然后打印一个 `'Hello` `World!'` 消息。

列表 2.5 使用 sleep 的第一个应用程序

```
import asyncio

async def hello_world_message() -> str:
    await asyncio.sleep(1)                  ❶
    return ‘Hello World!’

async def main() -> None:
hello_world_message()   ❷
    print(message)

asyncio.run(main())
```

❶ 暂停 `hello_world_message` 1 秒。

❷ 暂停主程序，直到 `hello_world_message` 完成。

当我们运行这个应用程序时，我们的程序将在打印 `'Hello` `World!'` 消息之前等待 1 秒。由于 `hello_world_message` 是一个协程，并且我们使用 `asyncio.sleep` 暂停它 1 秒，我们现在有 1 秒的时间可以运行其他代码并发执行。

在接下来的几个示例中，我们将大量使用 `sleep`，因此让我们花时间创建一个可重用的协程，它为我们睡眠并打印一些有用的信息。我们将把这个协程称为 `delay`。这将在下面的列表中展示。

列表 2.6 可重用延迟函数

```
import asyncio

async def delay(delay_seconds: int) -> int:
    print(f'sleeping for {delay_seconds} second(s)')
    await asyncio.sleep(delay_seconds)
    print(f'finished sleeping for {delay_seconds} second(s)')
    return delay_seconds
```

`delay` 将接收一个整数，表示我们希望函数睡眠的秒数，并在完成睡眠后将其返回给调用者。我们还将打印睡眠开始和结束的时间。这将帮助我们了解在协程暂停时，是否有其他代码正在并发运行。

为了使在未来的代码列表中引用这个实用函数更容易，我们将创建一个模块，在本书的其余部分需要时我们将导入它。我们还将在此模块中添加额外的可重用函数。我们将把这个模块称为 `util`，并将我们的延迟函数放在一个名为 `delay_functions.py` 的文件中。我们还将添加一个 `__init__.py` 文件，其中包含以下行，这样我们就可以很好地导入计时器：

```
from util.delay_functions import delay
```

从现在起，在这本书中，每当我们需要使用 `delay` 函数时，我们将使用 `from` `util` `import` `delay`。现在我们有了可重用的延迟协程，让我们将其与之前的协程 `add_one` 结合起来，看看我们是否可以使简单的加法在 `hello_world_message` 暂停时并发运行。

列表 2.7 运行两个协程

```
import asyncio
from util import delay

async def add_one(number: int) -> int:
    return number + 1

async def hello_world_message() -> str:
    await delay(1)
    return ‘Hello World!’

async def main() -> None:
    message = await hello_world_message()    ❶
    one_plus_one = await add_one(1)          ❷
    print(one_plus_one)
    print(message)

asyncio.run(main())
```

❶ 暂停主程序，直到 `hello_world_message` 返回。

❷ 暂停主程序，直到 `add_one` 返回。

当我们运行这个程序时，在打印出两个函数调用的结果之前，需要经过 1 秒钟。我们真正想要的是在`hello_world_message()`并发运行的同时立即打印出`add_one(1)`的值。那么为什么这段代码没有这样做呢？答案是`await`会暂停当前的协程，并且不会执行该协程内的任何其他代码，直到`await`表达式返回一个值。由于`hello_world_message`函数需要 1 秒钟才能返回一个值，主协程将会暂停 1 秒钟。在这种情况下，我们的代码表现得就像它是顺序执行的。这种行为在图 2.2 中得到了说明。

![02-02](img/02-02.png)

图 2.2 列表 2.7 的执行流程

在我们等待`delay(1)`完成时，`main`和`hello_world`都被暂停了。一旦它完成，`main`就会恢复并可以执行`add_one`。

我们希望摆脱这种顺序模型，并使`add_one`与`hello_world`并发运行。为了实现这一点，我们需要引入一个称为*任务*的概念。

## 2.3 使用任务进行并发运行

之前我们看到，当我们直接调用一个协程时，我们不会将其放入事件循环中运行。相反，我们得到一个协程对象，然后我们需要在它上面使用`await`关键字或者将其传递给`asyncio.run`来运行并获取一个值。仅使用这些工具，我们可以编写异步代码，但我们不能并发运行任何东西。为了并发运行协程，我们需要引入*任务*。

任务是围绕一个协程的包装器，它会在事件循环上尽可能快地调度一个协程的运行。这种调度和执行是非阻塞的，这意味着一旦我们创建了一个任务，我们就可以在任务运行的同时立即执行其他代码。这与使用`await`关键字的行为形成对比，`await`关键字是阻塞的，意味着我们会暂停整个协程，直到`await`表达式的结果返回。

我们可以创建任务并将它们调度到事件循环上立即运行的事实意味着我们可以大致同时执行多个任务。当这些任务包装了长时间运行的操作时，任何等待都会并发发生。为了说明这一点，让我们创建两个任务并尝试同时运行它们。

### 2.3.1 创建任务的基本知识

创建一个任务是通过使用`asyncio.create_task`函数实现的。当我们调用这个函数时，我们给它一个要运行的协程，它会立即返回一个任务对象。一旦我们有了任务对象，我们可以将其放入一个`await`表达式中，一旦它完成，就会提取返回值。

列表 2.8 创建任务

```
import asyncio
from util import delay

async def main():
    sleep_for_three = asyncio.create_task(delay(3))
    print(type(sleep_for_three))
    result = await sleep_for_three
    print(result)

asyncio.run(main())
```

在前面的列表中，我们创建了一个需要 3 秒钟才能完成的任务。我们还打印出了任务的类型，在这种情况下，`<class '_asyncio.Task'>`，以表明它与协程不同。

这里还有一个需要注意的事项，那就是我们的打印语句在我们运行任务后立即执行。如果我们只是对延迟协程使用了`await`，我们将在输出消息之前等待 3 秒钟。

一旦我们打印了我们的消息，我们就将`await`表达式应用于任务`sleep_for_three`。这将挂起我们的`main`协程，直到我们从任务中获得结果。

重要的是要知道，我们通常应该在应用程序的某个地方使用`await`关键字在我们的任务上。在列表 2.8 中，如果我们没有使用`await`，我们的任务将被安排运行，但几乎在`asyncio.run`关闭事件循环时立即停止并“清理”。在我们的应用程序中使用`await`任务也有对异常处理的影响，我们将在第三章中探讨。现在我们已经看到了如何创建任务并允许其他代码并发运行，我们可以学习如何同时运行多个长时间运行的操作。

### 2.3.2 并发运行多个任务

由于任务可以立即创建并且被安排为尽可能快地运行，这使我们能够并发运行许多长时间运行的任务。我们可以通过按顺序启动多个长时间运行的协程来实现这一点。

列表 2.9 并发运行多个任务

```
import asyncio
from util import delay

async def main():
    sleep_for_three = asyncio.create_task(delay(3))
    sleep_again = asyncio.create_task(delay(3))
    sleep_once_more = asyncio.create_task(delay(3))

    await sleep_for_three
    await sleep_again
    await sleep_once_more

asyncio.run(main())
```

在前面的列表中，我们启动了三个任务，每个任务需要 3 秒钟来完成。每次调用`create_task`都会立即返回，因此我们立即到达`await` `sleep_for_three`语句。之前我们提到，任务被安排为“尽可能快地”运行。通常情况下，这意味着在创建任务后第一次遇到`await`语句时，任何挂起的任务都会在`await`触发事件循环迭代时运行。

由于我们遇到了`await` `sleep_for_three`，所有三个任务开始运行，并将并发执行任何睡眠操作。这意味着列表 2.9 中的程序将在大约 3 秒内完成。我们可以通过图 2.3 可视化并发性，注意所有三个任务都在同时运行它们的睡眠协程。

![02-03](img/02-03.png)

图 2.3 列表 2.9 的执行流程

注意，在图 2.3 中，标记为 RUN delay(3)（在这种情况下，一些打印语句）的任务中的代码不会与其他任务并发运行；只有睡眠协程会并发运行。如果我们按顺序运行这些延迟操作，我们的应用程序运行时间将略超过 9 秒。通过这种方式并发运行，我们已经将这个应用程序的总运行时间减少了三倍！

注意：随着我们添加更多任务，这种好处会累积；如果我们启动了 10 个这样的任务，我们仍然需要大约 3 秒钟，这将给我们带来 10 倍的速度提升。

并行执行这些长时间运行的操作是 asyncio 真正发光发热的地方，它为我们应用程序的性能带来了显著的提升，但好处并不止于此。在 2.9 列表中，我们的应用程序在积极做些无用功，同时它等待 3 秒钟以完成我们的延迟协程。当我们的代码等待时，我们可以执行其他代码。作为一个例子，让我们假设我们想在运行一些长时间任务的同时每秒打印一条状态信息。

列表 2.10 在其他操作完成时运行代码

```
import asyncio
from util import delay

async def hello_every_second():
    for i in range(2):
        await asyncio.sleep(1)
        print("I'm running other code while I'm waiting!")

async def main():
    first_delay = asyncio.create_task(delay(3))
    second_delay = asyncio.create_task(delay(3))
    await hello_every_second()
    await first_delay
    await second_delay
```

在前面的列表中，我们创建了两个任务，每个任务需要 3 秒钟来完成。当这些任务等待时，我们的应用程序处于空闲状态，这给了我们运行其他代码的机会。在这个例子中，我们运行了一个协程`hello_every_second`，每秒打印一条信息 2 次。当我们的两个任务运行时，我们会看到输出信息，如下所示：

```
sleeping for 3 second(s)
sleeping for 3 second(s)
I'm running other code while I'm waiting!
I'm running other code while I'm waiting!
finished sleeping for 3 second(s)
finished sleeping for 3 second(s)
```

我们可以将执行流程想象成图 2.4 所示的那样。

![02-04](img/02-04.png)

图 2.4 列表 2.10 的执行流程

首先，我们启动两个睡眠 3 秒钟的任务；然后，当我们的两个任务空闲时，我们开始看到每秒打印出`I’m` `running` `other` `code` `while` `I’m` `waiting!`的信息。这意味着即使我们在运行耗时操作时，我们的应用程序仍然可以执行其他任务。

任务的一个潜在问题是它们可能需要不定的时间来完成。我们可能会希望停止一个耗时太长的任务。任务通过允许取消来支持这种用例。

## 2.4 取消任务和设置超时

网络连接可能不可靠。用户的连接可能因为网络减速而断开，或者一个 Web 服务器可能崩溃，留下现有的请求处于悬而未决的状态。当我们发起这类请求时，我们需要特别注意不要无限期地等待。这样做可能会导致我们的应用程序挂起，永远等待可能永远不会到来的结果。这也可能导致用户体验不佳；如果我们允许用户发起耗时太长的请求，他们不太可能永远等待响应。此外，我们可能希望允许用户在任务继续运行时有所选择。用户可能会主动决定事情耗时太长，或者他们可能想要停止他们错误发起的任务。

在我们之前的例子中，如果我们的任务需要无限期的时间，我们会陷入等待`await`语句完成而没有反馈的状态。如果我们想停止它们，我们也无法做到。asyncio 通过允许任务被取消以及允许它们指定超时来支持这两种情况。

### 2.4.1 取消任务

取消任务很简单。每个任务对象都有一个名为`cancel`的方法，我们可以随时调用它来停止任务。取消任务会导致当我们在`await`它时，该任务抛出一个`CancelledError`，然后我们可以根据需要处理它。

为了说明这一点，让我们假设我们启动了一个我们不想运行超过 5 秒钟的长时间运行的任务。如果任务在 5 秒内未完成，我们希望停止该任务，向用户报告它花费了太长时间，我们正在停止它。我们还希望每秒打印一个状态更新，以便向用户提供最新的信息，这样他们就不会在没有信息的情况下等待几秒钟。

列表 2.11 取消任务

```
import asyncio
from asyncio import CancelledError
from util import delay

async def main():
    long_task = asyncio.create_task(delay(10))

    seconds_elapsed = 0

    while not long_task.done():
        print('Task not finished, checking again in a second.')
        await asyncio.sleep(1)
        seconds_elapsed = seconds_elapsed + 1
        if seconds_elapsed == 5:
            long_task.cancel()

    try:
        await long_task
    except CancelledError:
        print('Our task was cancelled')

asyncio.run(main())
```

在前面的列表中，我们创建了一个需要 10 秒钟来运行的任务。然后我们创建了一个`while`循环来检查该任务是否完成。任务上的`done`方法如果任务已完成则返回`True`，否则返回`False`。每秒钟，我们检查任务是否完成，并记录我们已经检查了多少秒。如果我们的任务已经进行了 5 秒，我们将取消该任务。然后，我们将继续`await` `long_task`，我们会看到打印出`我们的任务已被取消`，这表明我们已经捕获了一个`CancelledError`。

关于取消的一个重要注意事项是，`CancelledError`只能从一个`await`语句中抛出。这意味着如果我们在一个任务执行纯 Python 代码时调用取消，该代码将一直运行到完成，直到我们遇到下一个`await`语句（如果有的话），然后可以抛出`CancelledError`。调用取消不会神奇地停止任务；它只会停止任务，如果你当前处于一个`await`点或其下一个`await`点。

### 2.4.2 使用`wait_for`设置超时和取消

每秒或在某些其他时间间隔检查，然后取消任务，就像我们在前面的例子中所做的那样，并不是处理超时的最简单方法。理想情况下，我们会有一个辅助函数，允许我们指定这个超时并为我们处理取消。

asyncio 通过一个名为`asyncio.wait_for`的函数提供此功能。此函数接受一个协程或任务对象，以及以秒为单位指定的超时。然后它返回一个我们可以`await`的协程。如果任务完成所需时间超过我们给出的超时时间，将引发`TimeoutException`。一旦达到超时阈值，任务将自动取消。

为了说明`wait_for`的工作原理，我们将查看一个案例，其中我们有一个需要 2 秒钟才能完成的任务，但我们只允许它 1 秒钟完成。当我们遇到`TimeoutError`异常时，我们将捕获该异常并检查任务是否被取消。

列表 2.12 使用`wait_for`为任务创建超时

```
import asyncio
from util import delay

async def main():
    delay_task = asyncio.create_task(delay(2))
    try:
        result = await asyncio.wait_for(delay_task, timeout=1)
        print(result)
    except asyncio.exceptions.TimeoutError:
        print('Got a timeout!')
        print(f'Was the task cancelled? {delay_task.cancelled()}')

asyncio.run(main())
```

当我们运行前面的列表时，我们的应用程序将大约需要 1 秒钟才能完成。1 秒后，我们的`wait_for`语句将引发一个`TimeoutError`，然后我们处理它。然后我们会看到我们的原始`delay`任务已被取消，以下输出如下：

```
sleeping for 2 second(s)
Got a timeout!
Was the task cancelled? True
```

如果任务执行时间超过预期，自动取消任务通常是一个好主意。否则，我们可能有一个协程无限期地等待，占用可能永远不会释放的资源。然而，在某些情况下，我们可能希望让我们的协程继续运行。例如，我们可能希望在经过一段时间后通知用户某事比预期花费的时间更长，但在超时时不取消任务。

要做到这一点，我们可以使用`asyncio.shield`函数来包装我们的任务。这个函数将防止取消我们传递的协程，给它一个“护盾”，这样取消请求就会被忽略。

列表 2.13 保护任务免受取消

```
import asyncio
from util import delay

async def main():
    task = asyncio.create_task(delay(10))

    try:
        result = await asyncio.wait_for(asyncio.shield(task), 5)
        print(result)
    except TimeoutError:
        print("Task took longer than five seconds, it will finish soon!")
        result = await task
        print(result)

asyncio.run(main())
```

在前面的列表中，我们首先创建一个任务来包装我们的协程。这与我们的第一个取消示例不同，因为我们需要在`except`块中访问任务。如果我们传递了一个协程，`wait_for`会将其包装在任务中，但我们无法引用它，因为它在函数内部是内部的。

然后，在`try`块内部，我们调用`wait_for`并将任务包装在`shield`中，这将防止任务被取消。在我们的异常块中，我们向用户打印一条有用的消息，让他们知道任务仍在运行，然后我们`await`最初创建的任务。这将允许它完整地完成，程序的输出将如下所示：

```
sleeping for 10 second(s)
Task took longer than five seconds!
finished sleeping for 10 second(s)
finished <function delay at 0x10e8cf820> in 10 second(s)
```

取消和屏蔽是有些棘手的话题，有几个值得注意的情况。我们下面介绍基础知识，但随着我们进入更复杂的情况，我们将更深入地探讨取消的工作原理。

我们现在已经介绍了任务和协程的基础知识。这些概念相互交织。在下一节中，我们将探讨任务和协程之间的关系，并更深入地了解 asyncio 的结构。

## 2.5 任务、协程、futures 和 awaitables

协程和任务都可以用在`await`表达式中。那么它们之间的共同点是什么呢？为了理解这一点，我们需要了解`future`以及`awaitable`。通常你不需要使用`future`，但了解它们是理解 asyncio 内部工作原理的关键。由于一些 API 返回`future`，我们将在本书的其余部分引用它们。

### 2.5.1 介绍 futures

`future`是一个 Python 对象，它包含一个你预期在未来某个时刻获得但可能尚未有的单一值。通常，当你创建一个`future`时，它围绕的值没有值，因为它还不存在。在这个状态下，它被认为是未完成的、未解决的或简单地未完成。然后，一旦你得到一个结果，你可以设置`future`的值。这将完成`future`；那时，我们可以认为它是完成的，并从`future`中提取结果。为了了解`future`的基本知识，让我们尝试创建一个，设置其值并提取该值。

列表 2.14 `future`的基本知识

```
from asyncio import Future

my_future = Future()

print(f'Is my_future done? {my_future.done()}')

my_future.set_result(42)

print(f'Is my_future done? {my_future.done()}')
print(f'What is the result of my_future? {my_future.result()}')
```

我们可以通过调用其构造函数来创建一个`future`。在这个时候，`future`上还没有结果集，因此调用其`done`方法将返回`False`。然后我们使用`set_result`方法设置`future`的值，这将标记`future`为`done`。或者，如果我们想在`future`上设置一个异常，我们可以调用`set_exception`。

注意：在设置结果之前我们不调用结果方法，因为如果这样做，`result`方法将抛出一个无效状态异常。

`future`也可以用在`await`表达式中。如果我们`await`一个`future`，这意味着“暂停直到`future`有一个可以工作的值被设置，一旦我有了值，醒来并让我处理它。”

为了理解这一点，让我们考虑一个创建返回`future`的 Web 请求的例子。返回`future`的请求应该立即完成，但由于请求需要一些时间，`future`尚未定义。然后，稍后，一旦请求完成，结果将被设置，然后我们可以访问它。如果你以前使用过 JavaScript，这个概念类似于*promises*。在 Java 世界中，这些被称为*completable futures*。

列表 2.15 等待一个`future`

```
from asyncio import Future
import asyncio

def make_request() -> Future:
    future = Future()
    asyncio.create_task(set_future_value(future))    ❶
    return future

async def set_future_value(future) -> None:
    await asyncio.sleep(1)                           ❷
    future.set_result(42)

async def main():
    future = make_request()
    print(f'Is the future done? {future.done()}')
    value = await future                             ❸
    print(f'Is the future done? {future.done()}')
    print(value)

asyncio.run(main())
```

❶ 创建一个任务以异步设置`future`的值。

❷ 在设置`future`的值之前等待 1 秒钟。

❸ 暂停主函数直到`future`的值被设置。

在前面的列表中，我们定义了一个函数`make_request`。在那个函数中，我们创建了一个`future`并创建了一个`task`，该`task`将在 1 秒后将`future`的结果异步设置。然后，在主函数中，我们调用`make_request`。当我们调用这个函数时，我们会立即得到一个没有结果的`future`；因此，它是未完成的。然后，我们`await`这个`future`。等待这个`future`将暂停`main`函数 1 秒钟，直到我们等待`future`的值被设置。一旦完成，`value`将是`42`，`future`是`done`的。

在`asyncio`的世界里，你很少需要处理`future`。尽管如此，你可能会遇到一些返回`future`的`asyncio` API，你可能需要与基于回调的代码一起工作，这可能需要`future`。你也可能需要自己阅读或调试一些`asyncio` API 代码。这些`asyncio` API 的实现高度依赖于`future`，因此了解它们是如何工作的非常有用。

### 2.5.2 `future`、`task`和协程之间的关系

任务和`future`之间存在紧密的关系。实际上，`task`直接继承自`future`。`future`可以被视为代表我们暂时不会拥有的一个值。`task`可以被视为一个协程和`future`的组合。当我们创建一个`task`时，我们创建了一个空的`future`并运行协程。然后，当协程完成，无论是异常还是结果，我们都会设置`future`的结果或异常。

考虑到未来和任务之间的关系，任务和协程之间是否存在类似的关系？毕竟，所有这些类型都可以用在 `await` 表达式中。

这些之间的共同点是 `Awaitable` 抽象基类。这个类定义了一个抽象的双下划线方法 __`await`__。我们不会深入讨论如何创建我们自己的 awaitables，但任何实现了 `__await__` 方法的对象都可以用在 `await` 表达式中。协程直接继承自 `Awaitable`，`futures` 也是如此。任务然后扩展了 `futures`，这给我们带来了如图 2.5 所示的继承图。

![02-05](img/02-05.png)

图 2.5 Awaitable 的类继承层次结构

从现在开始，我们将开始使用可以在 `await` 表达式中使用的对象称为 *awaitables*。你会在 asyncio 文档中经常看到 *awaitable* 这个术语被引用，因为许多 API 方法并不关心你传递的是协程、任务还是未来。

现在我们已经了解了协程、任务和未来的基础知识，我们如何评估它们的性能呢？到目前为止，我们只理论化了它们所需的时间。为了使事情更加严谨，让我们添加一些功能来测量执行时间。

## 2.6 使用装饰器测量协程执行时间

到目前为止，我们讨论了大致了解应用程序运行所需时间的方法，而没有进行计时。要真正理解和分析这些内容，我们需要引入一些代码来帮助我们跟踪这些信息。

作为第一次尝试，我们可以包装每个 `await` 语句并跟踪协程的开始和结束时间：

```
import asyncio
import time

async def main():
    start = time.time()
    await asyncio.sleep(1)
    end = time.time()
    print(f'Sleeping took {end - start} seconds')

asyncio.run(main())
```

然而，当我们有多个 `await` 语句和需要跟踪的任务时，这会很快变得混乱。一个更好的方法是找到一个可重用的方法来跟踪任何协程完成所需的时间。我们可以通过创建一个装饰器来实现这一点，该装饰器将为我们运行 `await` 语句（列表 2.16）。我们将这个装饰器称为 `async_timed`。

什么是装饰器？

*装饰器* 是 Python 中的一种模式，它允许我们在不改变现有函数代码的情况下为其添加功能。我们可以“拦截”一个函数在调用时的行为，并在该调用之前或之后应用我们想要的任何装饰器代码。装饰器是解决横切关注点的一种方式。以下列表展示了示例装饰器。

列表 2.16 用于计时协程的装饰器

```
import functools
import time
from typing import Callable, Any

def async_timed():
    def wrapper(func: Callable) -> Callable:
        @functools.wraps(func)
        async def wrapped(*args, **kwargs) -> Any:
            print(f'starting {func} with args {args} {kwargs}')
            start = time.time()
            try:
                return await func(*args, **kwargs)
            finally:
                end = time.time()
                total = end - start
                print(f'finished {func} in {total:.4f} second(s)')

        return wrapped

    return wrapper
```

在这个装饰器中，我们创建了一个名为 *wrapped* 的新协程。这是一个围绕我们的原始协程的包装器，它接受其参数 `*args` 和 `**kwargs`，调用一个 `await` 语句，然后返回结果。我们在开始运行函数时围绕那个 `await` 语句发送一条消息，在结束运行函数时发送另一条消息，以记录开始和结束时间，这与我们在早期开始时间和结束时间示例中所做的方式非常相似。现在，如列表 2.17 所示，我们可以在任何协程上放置这个注解，每次运行它时，我们都会看到它运行了多长时间。

列表 2.17 使用装饰器计时两个并发任务

```
import asyncio

@async_timed()
async def delay(delay_seconds: int) -> int:
    print(f'sleeping for {delay_seconds} second(s)')
    await asyncio.sleep(delay_seconds)
    print(f'finished sleeping for {delay_seconds} second(s)')
    return delay_seconds

@async_timed()
async def main():
    task_one = asyncio.create_task(delay(2))
    task_two = asyncio.create_task(delay(3))

    await task_one
    await task_two

asyncio.run(main())
```

当我们运行前面的列表时，我们会看到类似于以下内容的控制台输出：

```
starting <function main at 0x109111ee0> with args () {}
starting <function delay at 0x1090dc700> with args (2,) {}
starting <function delay at 0x1090dc700> with args (3,) {}
finished <function delay at 0x1090dc700> in 2.0032 second(s)
finished <function delay at 0x1090dc700> in 3.0003 second(s)
finished <function main at 0x109111ee0> in 3.0004 second(s)
```

我们可以看到，我们的两个`delay`调用分别在大约 2 秒和 3 秒内开始和完成，总共 5 秒。然而，请注意，我们的主协程只用了 3 秒就完成了，因为我们是在并发等待。

我们将在接下来的几章中使用这个装饰器和产生的输出来说明我们的协程执行所需的时间，以及它们何时开始和完成。这将给我们一个清晰的画面，了解我们在并发执行操作时看到性能提升的地方。

为了使在未来的代码列表中引用这个实用装饰器更容易，让我们将其添加到我们的`util`模块中。我们将把我们的计时器放在一个名为`async_timer.py`的文件中。我们还将向模块的`__init__.py`文件中添加一行，如下所示，以便我们可以优雅地导入计时器：

```
from util.async_timer import async_timed
```

在本书的其余部分，每当我们需要使用计时器时，我们将使用`from util import async_timed`。

现在我们可以使用我们的装饰器来理解 asyncio 在并发运行任务时可以提供的性能提升，我们可能会想尝试在我们的现有应用程序中到处使用 asyncio。这可以行得通，但我们需要小心，不要遇到任何可能降低我们应用程序性能的 asyncio 常见陷阱。

## 2.7 协程和任务的陷阱

当我们看到通过并发运行一些较长的任务可以获得性能提升时，我们可能会被诱惑在我们的应用程序的每个地方开始使用协程和任务。虽然这取决于你正在编写的应用程序，但仅仅将函数标记为`async`并将它们包装在任务中可能不会帮助提高应用程序的性能。在某些情况下，这可能会降低你应用程序的性能。

在尝试将你的应用程序异步化时，会出现两个主要错误。第一个是在不使用多进程的情况下尝试在任务或协程中运行 CPU 密集型代码；第二个是使用阻塞 I/O 密集型 API 而不使用多线程。

### 2.7.1 运行 CPU 密集型代码

我们可能有一些执行计算量大的函数，例如遍历一个大的字典或进行数学计算。当我们有多个这样的函数，并且它们有可能并发运行时，我们可能会想到将它们分别运行在不同的任务中。从概念上讲，这是一个好主意，但请记住，asyncio 有一个单线程的并发模型。这意味着我们仍然受到单线程和全局解释器锁的限制。

为了证明这一点，让我们尝试并发运行一些 CPU 密集型函数。

列表 2.18 尝试并发运行 CPU 密集型代码

```
import asyncio
from util import delay

@async_timed()
async def cpu_bound_work() -> int:
    counter = 0
    for i in range(100000000):
        counter = counter + 1
    return counter

@async_timed()
async def main():
    task_one = asyncio.create_task(cpu_bound_work())
    task_two = asyncio.create_task(cpu_bound_work())
    await task_one
    await task_two

asyncio.run(main())
```

当我们运行前面的列表时，我们会看到，尽管创建了两个任务，但我们的代码仍然顺序执行。首先，我们运行任务 1，然后运行任务 2，这意味着我们的总运行时间将是两次调用`cpu_bound_work`的总和：

```
starting <function main at 0x10a8f6c10> with args () {}
starting <function cpu_bound_work at 0x10a8c0430> with args () {}
finished <function cpu_bound_work at 0x10a8c0430> in 4.6750 second(s)
starting <function cpu_bound_work at 0x10a8c0430> with args () {}
finished <function cpu_bound_work at 0x10a8c0430> in 4.6680 second(s)
finished <function main at 0x10a8f6c10> in 9.3434 second(s)
```

观察上面的输出，我们可能会认为将所有代码都使用`async`和`await`没有缺点。毕竟，它最终花费的时间与顺序运行相同。然而，通过这样做，我们可能会遇到应用程序性能下降的情况。这在我们有其他包含`await`表达式的协程或任务时尤其如此。考虑创建两个 CPU 密集型任务与一个长时间运行的任务（如我们的`delay`协程）一起。

列表 2.19 CPU 密集型代码与任务

```
import asyncio
from util import async_timed, delay

@async_timed()
async def cpu_bound_work() -> int:
    counter = 0
    for i in range(100000000):
        counter = counter + 1
    return counter

@async_timed()
async def main():
    task_one = asyncio.create_task(cpu_bound_work())
    task_two = asyncio.create_task(cpu_bound_work())
    delay_task = asyncio.create_task(delay(4))
    await task_one
    await task_two
    await delay_task

asyncio.run(main())
```

运行前面的列表，我们可能会期望花费的时间与列表 2.18 相同。毕竟，`delay_task`不会与 CPU 密集型工作并行运行吗？在这个例子中不会，因为我们首先创建了两个 CPU 密集型任务，这实际上阻止了事件循环运行任何其他任务。这意味着我们应用程序的运行时间将是我们的两个`cpu_bound_work`任务完成所需时间的总和加上我们的`delay`任务所花费的 4 秒钟。

如果我们需要执行 CPU 密集型工作，同时还想使用`async` / `await`语法，我们可以这样做。为此，我们仍然需要使用多进程，并需要告诉 asyncio 在*进程池*中运行我们的任务。我们将在第六章学习如何做到这一点。

### 2.7.2 运行阻塞 API

我们也可能倾向于通过将它们包装在协程中来使用现有的用于 I/O 密集型操作的库。然而，这会产生与 CPU 密集型操作相同的问题。这些 API 会阻塞`main`线程。因此，当我们在一个协程中运行阻塞的 API 调用时，我们实际上是在阻塞事件循环线程本身，这意味着我们阻止了任何其他协程或任务的执行。阻塞 API 调用的例子包括`requests`库或`time.sleep`。一般来说，任何不是协程且执行 I/O 操作或进行耗时 CPU 操作的函数都可以被认为是阻塞的。

例如，让我们尝试三次并发获取[www.example.com](http://www.example.com)的状态码，使用`requests`库。当我们运行这个时，由于我们是在并发运行，我们预计这个应用程序将花费大约获取状态码一次所需的时间来完成。

列表 2.20 在协程中不正确地使用阻塞 API

```
import asyncio
import requests
from util import async_timed

@async_timed()
async def get_example_status() -> int:
    return requests.get('http:/ / www .example .com').status_code

@async_timed()
async def main():
    task_1 = asyncio.create_task(get_example_status())
    task_2 = asyncio.create_task(get_example_status())
    task_3 = asyncio.create_task(get_example_status())
    await task_1
    await task_2
    await task_3

asyncio.run(main())
```

当运行前面的列表时，我们将看到类似于以下输出的内容。注意，主协程的总运行时间大致是所有任务获取我们运行的状态所需时间的总和，这意味着我们没有获得任何并发优势：

```
starting <function main at 0x1102e6820> with args () {}
starting <function get_example_status at 0x1102e6700> with args () {}
finished <function get_example_status at 0x1102e6700> in 0.0839 second(s)
starting <function get_example_status at 0x1102e6700> with args () {}
finished <function get_example_status at 0x1102e6700> in 0.0441 second(s)
starting <function get_example_status at 0x1102e6700> with args () {}
finished <function get_example_status at 0x1102e6700> in 0.0419 second(s)
finished <function main at 0x1102e6820> in 0.1702 second(s)
```

这再次是因为 `requests` 库是阻塞的，这意味着它将阻塞运行在其上的任何线程。由于 asyncio 只有一个线程，因此 `requests` 库会阻止事件循环进行并发操作。

通常情况下，你现在使用的多数 API 都是阻塞的，并且不能与 asyncio 无缝工作。你需要使用支持协程并利用非阻塞套接字的库。这意味着，如果你使用的库不返回协程，并且你自己的协程中没有使用 `await`，那么你很可能会进行阻塞调用。

在上面的示例中，我们可以使用像 aiohttp 这样的库，它使用非阻塞套接字并返回协程以获得适当的并发性。我们将在第四章中介绍这个库。

如果你需要使用 `requests` 库，你仍然可以使用 `async` 语法，但你需要明确告诉 asyncio 使用带有 *线程池执行器* 的多线程。我们将在第七章中看到如何做到这一点。

我们现在已经看到了在使用 asyncio 时需要注意的一些事情，并构建了一些简单的应用程序。到目前为止，我们还没有自己创建或配置事件循环，而是依赖便利的方法来为我们完成这些工作。接下来，我们将学习如何创建事件循环，这将使我们能够访问更底层的 asyncio 功能和事件循环配置属性。

## 2.8 访问和手动管理事件循环

到目前为止，我们一直使用方便的 `asyncio.run` 来运行我们的应用程序，并在幕后为我们创建事件循环。鉴于其易用性，这是创建事件循环的首选方法。然而，可能存在我们不想使用 `asyncio.run` 提供的功能的情况。例如，我们可能想要执行自定义逻辑来停止与 `asyncio.run` 所做不同的任务，例如让任何剩余的任务完成而不是停止它们。

此外，我们可能还想访问事件循环本身上的方法。这些方法通常是低级别的，因此应该谨慎使用。然而，如果你想要执行任务，例如直接与套接字工作或安排在未来的某个时间运行的任务，你需要访问事件循环。虽然我们不会，也不应该，大量管理事件循环，但有时这将是必要的。

### 2.8.1 手动创建事件循环

我们可以通过使用 `asyncio.new_event_loop` 方法来创建事件循环。这将返回一个事件循环实例。有了这个，我们就有了访问事件循环提供的所有底层方法。有了事件循环，我们可以访问一个名为 `run_until_complete` 的方法，它接受一个协程并在其完成前运行它。一旦我们完成事件循环，我们需要关闭它以释放它所使用的任何资源。这通常应该在 `finally` 块中完成，这样任何抛出的异常都不会阻止我们关闭循环。使用这些概念，我们可以创建一个循环并运行 asyncio 应用程序。

列表 2.21 手动创建事件循环

```
import asyncio

async def main():
    await asyncio.sleep(1)

loop = asyncio.new_event_loop()

try:
    loop.run_until_complete(main())
finally:
    loop.close()
```

列表中的代码与我们调用`asyncio.run`时发生的情况类似，区别在于这不会取消任何剩余的任务。如果我们想要任何特殊的清理逻辑，我们将在`finally`子句中这样做。

### 2.8.2 访问事件循环

有时，我们可能需要访问当前运行的事件循环。asyncio 公开了`asyncio.get_running_loop`函数，允许我们获取当前事件循环。作为一个例子，让我们看看`call_soon`，它将在事件循环的下一个迭代上安排一个函数运行。

列表 2.22 访问事件循环

```
import asyncio

def call_later():
    print("I'm being called in the future!")
async def main():
    loop = asyncio.get_running_loop()
    loop.call_soon(call_later)
    await delay(1)

asyncio.run(main())
```

在前面的列表中，我们的主协程使用`asyncio.get` `_running_loop`获取事件循环，并告诉它运行`call_later`，该函数将在事件循环的下一个迭代上运行。此外，还有一个`asyncio.get_event` `_loop`函数，允许你访问事件循环。

如果在未运行事件循环时调用此函数，它可能会创建一个新的事件循环，从而导致奇怪的行为。建议使用`get_ running_loop`，因为它会在事件循环未运行时抛出异常，避免任何意外。

虽然我们不应该在我们的应用程序中频繁使用事件循环，但有时我们仍需要配置事件循环的设置或使用底层函数。我们将在下一节关于*调试* *模式*中看到一个配置事件循环的例子。

## 2.9 使用调试模式

在前面的章节中，我们提到了协程应该在应用程序的某个点上始终被等待。我们也看到了在协程和任务中运行 CPU 密集型和其他阻塞代码的缺点。然而，判断一个协程是否在 CPU 上花费了太多时间，或者我们是否在应用程序中不小心遗漏了一个`await`，可能有些困难。幸运的是，asyncio 为我们提供了一个调试模式来帮助我们诊断这些情况。

当我们在`debug`模式下运行时，如果协程或任务运行时间超过 100 毫秒，我们会看到一些有用的日志消息。此外，如果我们没有`await`一个协程，会抛出一个异常，因此我们可以看到在哪里正确添加`await`。有几种不同的方式可以在调试模式下运行。

### 2.9.1 使用 asyncio.run

我们用来运行协程的`asyncio.run`函数公开了一个`debug`参数。默认情况下，这个参数设置为`False`，但我们可以将其设置为`True`以启用调试模式：

```
asyncio.run(coroutine(), debug=True)
```

### 2.9.2 使用命令行参数

通过在启动 Python 应用程序时传递命令行参数，我们可以启用调试模式。为此，我们应用`-X` `dev`：

```
python3 -X dev program.py
```

### 2.9.3 使用环境变量

我们还可以通过设置`PYTHONASYNCIODEBUG`变量为`1`来使用环境变量启用调试模式：

```
PYTHONASYINCIODEBUG=1 python3 program.py
```

注意：在 Python 3.9 之前的版本中，调试模式下存在一个错误。当使用`asyncio.run`时，只有`boolean`调试参数将工作。命令行参数和环境变量只有在手动管理事件循环时才会工作。

在调试模式下，当协程运行时间过长时，我们会看到记录的具有信息性的消息。让我们通过尝试在任务中运行 CPU 密集型代码来测试这一点，看看是否会收到警告，如下列所示。

列表 2.23 在调试模式下运行 CPU 密集型代码

```
import asyncio
from util import async_timed

@async_timed()
async def cpu_bound_work() -> int:
    counter = 0
    for i in range(100000000):
        counter = counter + 1
    return counter

async def main() -> None:
    task_one = asyncio.create_task(cpu_bound_work())
    await task_one

asyncio.run(main(), debug=True)
```

当运行此操作时，我们会看到一个有用的消息，表明`task_one`花费了太多时间，因此阻止了事件循环运行任何其他任务：

```
Executing <Task finished name='Task-2' coro=<cpu_bound_work() done, defined at listing_2_9.py:5> result=100000000 created at tasks.py:382> took 4.829 seconds
```

这对于调试可能无意中进行的阻塞调用的问题很有帮助。默认设置会在协程运行时间超过 100 毫秒时记录一个警告，但这可能比我们希望的更长或更短。要更改此值，我们可以通过像列表 2.24 中那样访问事件循环并设置`slow_callback_duration`来设置慢速回调持续时间。这是一个表示我们希望慢速回调持续时间秒数的浮点值。

列表 2.24 更改慢速回调持续时间

```
import asyncio

async def main():
    loop = asyncio.get_event_loop()
    loop.slow_callback_duration = .250

asyncio.run(main(), debug=True)
```

上述列表将慢速回调持续时间设置为 250 毫秒，这意味着如果任何协程运行时间超过 250 毫秒的 CPU 时间，我们将得到一条打印出来的消息。

## 摘要

+   我们已经学会了如何使用`async`关键字创建协程。协程可以在阻塞操作上挂起其执行。这允许其他协程运行。一旦协程挂起的操作完成，我们的协程将醒来并从上次离开的地方继续执行。

+   我们学会了在协程调用前使用`await`来运行它并等待它返回一个值。为此，包含`await`的协程将挂起其执行，等待结果。这允许其他协程在第一个协程等待其结果时运行。

+   我们已经学会了如何使用`asyncio.run`来执行单个协程。我们可以使用此函数来运行作为我们应用程序主要入口点的协程。

+   我们已经学会了如何使用任务来并发运行多个长时间运行的操作。任务是对协程的封装，将在事件循环上运行。当我们创建一个任务时，它将被安排在尽可能早的时间在事件循环上运行。

+   我们已经学会了如何取消任务以停止它们，以及如何为任务添加超时以防止它们无限期地运行。取消任务将在我们等待它时引发`CancelledError`。如果我们对任务应该运行多长时间有限制，我们可以通过使用`asycio.wait_for`来设置超时。

+   我们已经学会了避免在使用 asyncio 时新手常犯的常见问题。第一个问题是将 CPU 密集型代码运行在协程中。由于我们仍然是单线程的，CPU 密集型代码会阻塞事件循环运行其他协程。第二个问题是阻塞 I/O，因为我们不能使用常规库与 asyncio 一起使用，你必须使用返回协程的 asyncio 特定库。如果你的协程中没有 `await`，你应该考虑它是可疑的。尽管如此，我们仍然有方法在使用 asyncio 时使用 CPU 密集型和阻塞 I/O，这些方法将在第六章和第七章中讨论。

+   我们已经学会了如何使用调试模式。调试模式可以帮助我们诊断 asyncio 代码中的常见问题，例如在协程中运行 CPU 密集型代码。
