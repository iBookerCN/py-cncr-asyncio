# 11 同步

本章涵盖

+   单线程并发问题

+   使用锁来保护关键部分

+   使用信号量来限制并发

+   使用事件来通知任务

+   使用条件来通知任务和获取资源

当我们使用多线程和多进程编写应用程序时，在使用非原子操作时必须担心竞态条件。像并发增加一个整型变量这样简单的事情都可能引起微妙且难以复现的错误。然而，当我们使用 asyncio 时，我们始终在单个线程上操作（除非我们与多线程和多进程交互），那么这难道不是意味着我们不需要担心竞态条件吗？实际上事情并没有这么简单。

虽然 asyncio 的单线程特性消除了多线程或多进程应用程序中可能发生的某些并发错误，但它们并没有完全消除。虽然你很可能不需要经常使用同步与 asyncio 一起工作，但仍然有一些情况下我们需要这些结构。asyncio 的同步原语可以帮助我们防止单线程并发模型特有的错误。

同步原语不仅限于防止并发错误，还有其他用途。例如，我们可能正在使用一个 API，根据我们与供应商的合同，我们只能并发地发出少量请求，或者我们可能担心某个 API 会被请求过载。我们可能还有一个工作流程，其中包含多个需要在有新数据可用时被通知的工作者。

在本章中，我们将探讨一些示例，展示如何在我们的 asyncio 代码中引入竞态条件，并学习如何使用锁和其他并发原语来解决这些问题。我们还将学习如何使用信号量来限制并发并控制对共享资源（如数据库连接池）的访问。最后，我们将探讨事件和条件，这些事件和条件可以用来在发生某些情况时通知任务，并在那时获取共享资源。

## 11.1 理解单线程并发错误

在早期关于多进程和多线程的章节中，回想一下，当我们处理在不同进程和线程之间共享的数据时，我们必须担心竞态条件。这是因为一个线程或进程可能在另一个线程或进程修改数据时读取数据，导致不一致的状态，从而损坏数据。

这种损坏部分是由于某些操作不是原子的，这意味着虽然它们看起来像是一个操作，但在底层实际上由多个单独的操作组成。我们在第六章中给出的例子是处理一个整型变量的增加；首先，我们读取当前值，然后增加它，然后将其重新赋值回变量。这给其他线程和进程提供了充足的机会在数据不一致的状态下获取数据。

在单线程并发模型中，我们避免了由非原子操作引起的竞态条件。在 asyncio 的单线程模型中，我们只有一个线程在任何给定时间执行一行 Python 代码。这意味着即使一个操作是非原子的，我们也会始终将其运行到完成，而不会让其他协程读取不一致的状态信息。

为了证明这一点，让我们尝试重新创建第七章中我们查看的竞态条件，其中多个线程试图实现一个共享计数器。我们不会让多个线程修改变量，而是会有多个任务。我们将重复这一过程 1,000 次，并断言我们得到正确的值。

列表 11.1 尝试创建竞态条件

```
import asyncio

counter: int = 0

async def increment():
    global counter
    await asyncio.sleep(0.01)
    counter = counter + 1
async def main():
    global counter
    for _ in range(1000):
        tasks = [asyncio.create_task(increment()) for _ in range(100)]
        await asyncio.gather(*tasks)
        print(f'Counter is {counter}')
        assert counter == 100
        counter = 0

asyncio.run(main())
```

在前面的列表中，我们创建了一个递增协程函数，该函数将 1 加到全局计数器上，并添加了 1 毫秒的延迟来模拟慢速操作。在我们的主协程中，我们创建了 100 个任务来递增计数器，然后使用`gather`并发运行它们。然后我们断言我们的计数器是预期的值，由于我们运行了 100 个递增任务，这个值应该始终是 100。运行这个程序，你应该看到我们得到的值始终是 100，即使整数递增是非原子的。如果我们用多个线程而不是协程来运行，我们应该在执行过程中看到我们的断言在某些时候失败。

这是否意味着在单线程并发模型中，我们已经找到了完全避免竞态条件的方法？不幸的是，情况并非如此。虽然我们避免了单个非原子操作可能引起错误的情况，但我们仍然存在多个操作执行顺序错误可能引起问题的状况。为了看到这一点，让我们让 asyncio 眼中的整数递增变得非原子。

为了做到这一点，我们将复制在递增全局计数器时底层发生的情况。我们读取全局值，递增它，然后写回。基本思想是，如果其他代码在协程在`await`上挂起时修改状态，一旦`await`完成，我们可能处于不一致的状态。

列表 11.2 单线程竞态条件

```
import asyncio

counter: int = 0

async def increment():
    global counter
    temp_counter = counter
    temp_counter = temp_counter + 1
    await asyncio.sleep(0.01)
    counter = temp_counter

async def main():
    global counter
    for _ in range(1000):
        tasks = [asyncio.create_task(increment()) for _ in range(100)]
        await asyncio.gather(*tasks)
        print(f'Counter is {counter}')
        assert counter == 100
        counter = 0

asyncio.run(main())
```

我们不是直接使用增量协程来增加计数器，而是首先将其读入一个临时变量，然后通过一个临时计数器增加一个。然后我们`await` `asyncio.sleep`来模拟慢速操作，挂起我们的协程，然后我们才将其重新赋值回全局计数器变量。运行此代码，你应该会立即看到此代码因断言错误而失败，并且我们的计数器始终被设置为`1`！每个协程首先读取计数器的值，该值为`0`，将其存储到临时值中，然后进入睡眠状态。由于我们单线程，每个对临时变量的读取都是顺序执行的，这意味着每个协程都将计数器的值存储为`0`，然后将其增加到`1`。然后，一旦睡眠结束，每个协程都将计数器的值设置为`1`，这意味着尽管我们运行了 100 个协程来增加我们的计数器，但我们的计数器始终是`1`。请注意，如果你删除`await`表达式，事情将按正确的顺序进行，因为在`await`点暂停时没有机会修改应用程序状态。

这确实是一个简单且有些不切实际的例子。为了更好地了解这种情况可能何时发生，让我们创建一个稍微复杂一点的竞争条件。想象一下，我们正在实现一个向已连接用户发送消息的服务器。在这个服务器中，我们保留一个用户名到套接字的字典，我们可以使用它向这些用户发送消息。当用户断开连接时，将运行一个回调，该回调将从字典中删除用户并关闭他们的套接字。由于我们在断开连接时关闭套接字，尝试发送任何其他消息将因异常而失败。如果我们正在发送消息的过程中用户断开连接会发生什么？让我们假设期望的行为是，如果我们在开始发送消息时用户是已连接的，则所有用户都应该收到消息。

为了测试这一点，让我们实现一个模拟套接字。这个模拟套接字将有一个`send`协程和一个`close`方法。我们的`send`协程将模拟通过慢速网络发送消息。这个协程还将检查一个标志以查看我们是否已经关闭了套接字，如果是的话，它将抛出一个异常。

然后，我们将创建一个包含一些已连接用户的字典，并为每个用户创建模拟套接字。我们将向每个用户发送消息，并在发送消息的同时手动触发单个用户的断开连接，以查看会发生什么。

列表 11.3 字典中的竞争条件

```
import asyncio

class MockSocket:
    def __init__(self):
        self.socket_closed = False

    async def send(self, msg: str):                ❶
        if self.socket_closed:
            raise Exception('Socket is closed!')
        print(f'Sending: {msg}')
        await asyncio.sleep(1)
        print(f'Sent: {msg}')

    def close(self):
        self.socket_closed = True

user_names_to_sockets = {'John': MockSocket(),
                         'Terry': MockSocket(),
                         'Graham': MockSocket(),
                         'Eric': MockSocket()}

async def user_disconnect(username: str):          ❷
    print(f'{username} disconnected!')
    socket = user_names_to_sockets.pop(username)
    socket.close()

async def message_all_users():                     ❸
    print('Creating message tasks')
    messages = [socket.send(f'Hello {user}')
                for user, socket in
                user_names_to_sockets.items()]
    await asyncio.gather(*messages)

async def main():
    await asyncio.gather(message_all_users(), user_disconnect('Eric'))

asyncio.run(main())
```

❶ 模拟向客户端发送消息的慢速发送。

❷ 断开一个用户并从应用程序内存中删除他们。

❸ 同时向所有用户发送消息。

如果你运行此代码，你将看到应用程序崩溃，并显示以下输出：

```
Creating message tasks
Eric disconnected!
Sending: Hello John
Sending: Hello Terry
Sending: Hello Graham
Traceback (most recent call last):
  File 'chapter_11/listing_11_3.py', line 45, in <module>
    asyncio.run(main())
  File "asyncio/runners.py", line 44, in run
    return loop.run_until_complete(main)
  File "python3.9/asyncio/base_events.py", line 642, in run_until_complete
    return future.result()
  File 'chapter_11/listing_11_3.py', line 42, in main
    await asyncio.gather(message_all_users(), user_disconnect('Eric'))
  File 'chapter_11/listing_11_3.py', line 37, in message_all_users
    await asyncio.gather(*messages)
  File 'chapter_11/listing_11_3.py', line 11, in send
    raise Exception('Socket is closed!')
Exception: Socket is closed!
```

在这个例子中，我们首先创建消息任务，然后我们 `await`，挂起我们的 `message_all_users` 协程。这给了 `user_disconnect('Eric')` 运行的机会，这将关闭 Eric 的套接字并将其从 `user_names_to_sockets` 字典中删除。一旦完成，`message_all_users` 将恢复；我们开始发送消息。由于 Eric 的套接字已关闭，我们看到一个异常，并且他不会收到我们打算发送的消息。请注意，我们还修改了 `user_names_to_sockets` 字典。如果我们需要使用这个字典并且依赖于 Eric 仍然在其中，我们可能会遇到异常或另一个错误。

这些是在单线程并发模型中你倾向于看到的错误类型。你遇到一个 `await` 暂停点，另一个协程运行并修改一些共享状态，一旦它恢复，就会以不期望的方式改变它。多线程并发错误和单线程并发错误的关键区别在于，在多线程应用程序中，任何修改可变状态的地方都可能发生竞态条件。在单线程并发模型中，你需要在 `await` 点修改可变状态。既然我们已经了解了单线程模型中的并发错误类型，让我们看看如何通过使用 asyncio 锁来避免它们。

## 11.2 锁

*asyncio* *锁* 的操作方式与 `multiprocessing` 和 `multithreading` 模块中的锁类似。我们获取一个锁，在临界区内部执行工作，完成后释放锁，让其他感兴趣的方获取它。主要区别是 asyncio 锁是可等待的对象，当它们被阻塞时，会挂起协程的执行。这意味着当一个协程被阻塞等待获取锁时，其他代码可以运行。此外，asyncio 锁也是异步上下文管理器，使用它们的推荐方式是 `async` `with` 语法。

为了熟悉锁的工作方式，让我们看看一个简单的例子，其中两个协程之间共享一个锁。我们将获取锁，这将防止其他协程在锁被释放之前在临界区运行代码。

列表 11.4 使用 asyncio 锁

```
import asyncio
from asyncio import Lock
from util import delay

async def a(lock: Lock):
    print('Coroutine a waiting to acquire the lock')
    async with lock:
        print('Coroutine a is in the critical section')
        await delay(2)
    print('Coroutine a released the lock')
async def b(lock: Lock):
    print('Coroutine b waiting to acquire the lock')
    async with lock:
        print('Coroutine b is in the critical section')
        await delay(2)
    print('Coroutine b released the lock')

async def main():
    lock = Lock()
    await asyncio.gather(a(lock), b(lock))

asyncio.run(main())
```

当我们运行前面的列表时，我们将看到协程 `a` 首先获取锁，而协程 `b` 将等待直到 `a` 释放锁。一旦 `a` 释放锁，`b` 就可以在临界区执行其工作，给我们以下输出：

```
Coroutine a waiting to acquire the lock
Coroutine a is in the critical section
sleeping for 2 second(s)
Coroutine b waiting to acquire the lock
finished sleeping for 2 second(s)
Coroutine a released the lock
Coroutine b is in the critical section
sleeping for 2 second(s)
finished sleeping for 2 second(s)
Coroutine b released the lock
```

在这里我们使用了 `async` `with` 语法。如果我们愿意，我们可以在锁上使用 `acquire` 和 `release` 方法，如下所示：

```
await lock.acquire()
try:
    print('In critical section')
finally:
    lock.release()
```

话虽如此，最佳实践是在可能的情况下使用 `async` `with` 语法。

需要注意的一个重要事项是我们是在 `main` 协程内部创建了锁。由于锁是在我们创建的协程之间全局共享的，我们可能会想将其作为一个全局变量来避免每次都传递它，如下所示：

```
lock = Lock()

# coroutine definitions

async def main():
    await asyncio.gather(a(), b())
```

如果我们这样做，我们很快就会看到崩溃，并报告多个事件循环的错误：

```
Task <Task pending name='Task-3' coro=<b()> got Future <Future pending> attached to a different loop
```

为什么只是移动了锁的定义就会发生这种情况？这是 asyncio 库的一个令人困惑的怪癖，并不仅限于锁。大多数 asyncio 中的对象都提供了一个可选的 loop 参数，允许你指定要运行的特定事件循环。当这个参数未提供时，asyncio 会尝试获取当前正在运行的事件循环，但如果没有，它会创建一个新的。在上面的例子中，创建一个 `Lock` 会创建一个新的事件循环，因为当我们的脚本首次运行时，我们还没有创建一个。然后，`asyncio.run(main())` 创建了第二个事件循环，当我们尝试使用我们的锁时，我们会混合这两个独立的事件循环，这会导致崩溃。

这种行为足够复杂，以至于在 Python 3.10 中，事件循环参数将被移除，这种令人困惑的行为将消失，但在此之前，你需要在使用全局 asyncio 变量时仔细考虑这些情况。

现在我们已经了解了基础知识，让我们看看如何使用锁来解决列表 11.3 中的错误，我们尝试向一个我们过早关闭套接字的用户发送消息。解决这个问题的想法是在两个地方使用锁：首先，当用户断开连接时，其次，当我们向用户发送消息时。这样，如果在我们发送消息时发生断开连接，我们将等待它们全部完成，然后再最终关闭任何套接字。

列表 11.5 使用锁来避免竞态条件

```
import asyncio
from asyncio import Lock

class MockSocket:
    def __init__(self):
        self.socket_closed = False

    async def send(self, msg: str):
        if self.socket_closed:
            raise Exception('Socket is closed!')
        print(f'Sending: {msg}')
        await asyncio.sleep(1)
        print(f'Sent: {msg}')

    def close(self):
        self.socket_closed = True

user_names_to_sockets = {'John': MockSocket(),
                         'Terry': MockSocket(),
                         'Graham': MockSocket(),
                         'Eric': MockSocket()}

async def user_disconnect(username: str, user_lock: Lock):
    print(f'{username} disconnected!')
    async with user_lock:                                ❶
        print(f'Removing {username} from dictionary')
        socket = user_names_to_sockets.pop(username)
        socket.close()

async def message_all_users(user_lock: Lock):
    print('Creating message tasks')
    async with user_lock:                                ❷
        messages = [socket.send(f'Hello {user}')
                    for user, socket in
                    user_names_to_sockets.items()]
        await asyncio.gather(*messages)

async def main():
    user_lock = Lock()
    await asyncio.gather(message_all_users(user_lock),
                         user_disconnect('Eric', user_lock))

asyncio.run(main())
```

❶ 在移除用户和关闭套接字之前获取锁。

❷ 在发送之前获取锁。

当我们运行以下列表时，我们不会再看到任何崩溃，并会得到以下输出：

```
Creating message tasks
Eric disconnected!
Sending: Hello John
Sending: Hello Terry
Sending: Hello Graham
Sending: Hello Eric
Sent: Hello John
Sent: Hello Terry
Sent: Hello Graham
Sent: Hello Eric
Removing Eric from dictionary
```

我们首先获取锁并创建消息任务。在这个过程中，埃里克断开了连接，断开连接中的代码试图获取锁。由于`message_` `all_users`仍然持有锁，我们需要等待它完成才能运行断开连接中的代码。这样可以让所有消息在关闭套接字之前发送完毕，防止我们的错误。

你可能不会经常需要在 asyncio 代码中使用锁，因为许多并发问题可以通过其单线程特性避免。即使发生竞态条件，有时你也可以重构你的代码，使得状态在协程挂起时不会被修改（例如，使用不可变对象）。当你不能以这种方式重构时，锁可以强制以期望的同步顺序发生修改。现在我们了解了使用锁避免并发错误的原理，让我们看看如何使用同步在 asyncio 应用程序中实现新功能。

## 11.3 使用信号量限制并发

我们的应用程序需要使用的资源通常是有限的。我们可能只能同时使用有限数量的数据库连接；我们可能只有有限数量的 CPU，我们不想过载它们；或者我们可能正在使用一个 API，它只允许基于我们当前的订阅定价进行少数并发请求。我们也可能在使用我们自己的内部 API，并担心过载它，实际上是对我们自己发起分布式拒绝服务攻击。

*信号量*是一种可以帮助我们解决这些情况的构造。信号量的工作方式与锁非常相似，我们都可以获取它和释放它，主要区别在于我们可以多次获取它，直到达到我们指定的限制。内部，信号量跟踪这个限制；每次我们获取信号量时，我们都会减少限制，每次我们释放信号量时，我们都会增加它。如果计数达到零，任何进一步的获取信号量的尝试都将阻塞，直到有人调用释放并增加计数。为了将我们刚刚学到的与锁的平行，你可以将锁视为一个限制为一次的信号量的特殊情况。

要看到信号量的实际应用，让我们构建一个简单的例子，其中我们只想同时运行两个任务，但总共需要运行四个任务。为此，我们将创建一个限制为两个的`信号量`并在我们的协程中`获取`它。

列表 11.6 使用信号量

```
import asyncio
from asyncio import Semaphore

async def operation(semaphore: Semaphore):
    print('Waiting to acquire semaphore...')
    async with semaphore:
        print('Semaphore acquired!')
        await asyncio.sleep(2)
    print('Semaphore released!')

async def main():
    semaphore = Semaphore(2)
    await asyncio.gather(*[operation(semaphore) for _ in range(4)])

asyncio.run(main())
```

在我们的主协程中，我们创建了一个限制为两个的信号量，表示我们可以在额外的获取尝试开始阻塞之前获取它两次。然后我们创建了四个对`operation`的并发调用——这个协程使用`async` `with`块获取信号量，并通过 sleep 模拟一些阻塞工作。当我们运行这个程序时，我们将看到以下输出：

```
Waiting to acquire semaphore...
Semaphore acquired!
Waiting to acquire semaphore...
Semaphore acquired!
Waiting to acquire semaphore...
Waiting to acquire semaphore...
Semaphore released!
Semaphore released!
Semaphore acquired!
Semaphore acquired!
Semaphore released!
Semaphore released!
```

由于我们的信号量在阻塞之前只允许获取两次，所以我们的前两个任务成功获取了锁，而其他两个任务则在等待前两个任务释放信号量。一旦前两个任务的工作完成并且我们释放了信号量，其他两个任务就可以获取信号量并开始它们的工作。

让我们将这个模式应用到实际用例中。让我们想象你正在为一个资金紧张、现金短缺的初创公司工作，你刚刚与第三方 REST API 供应商建立了合作关系。他们的合同对于无限查询特别昂贵，但他们提供了一个允许只有 10 个并发请求的计划，这更加经济实惠。如果你同时发起超过 10 个请求，他们的 API 将返回状态码 429（请求过多）。你可以发送一组请求并在收到 429 时重试，但这效率低下，并且会给供应商的服务器带来额外的负载，这可能不会让他们的网站可靠性工程师感到高兴。更好的方法是创建一个限制为 10 的信号量，并在发起 API 请求时获取它。在请求时使用信号量将确保在任何给定时间你只有 10 个请求在运行。

让我们看看如何使用 aiohttp 库来做这件事。我们将向一个示例 API 发送 1,000 个请求，但使用信号量限制总并发请求为 10。请注意，aiohttp 有我们可以调整的连接限制，默认情况下它一次只允许 100 个连接。通过调整这个限制，我们可以实现以下相同的效果。

列表 11.7 使用信号量限制 API 请求

```
import asyncio
from asyncio import Semaphore
from aiohttp import ClientSession

async def get_url(url: str,
                  session: ClientSession,
                  semaphore: Semaphore):
    print('Waiting to acquire semaphore...')
    async with semaphore:
        print('Acquired semaphore, requesting...')
        response = await session.get(url)
        print('Finished requesting')
        return response.status

async def main():
    semaphore = Semaphore(10)
    async with ClientSession() as session:
        tasks = [get_url('https:/ / www .example .com', session, semaphore)
                 for _ in range(1000)]
        await asyncio.gather(*tasks)

asyncio.run(main())
```

虽然输出将取决于外部延迟因素而不确定，但你应该看到类似以下内容的输出：

```
Acquired semaphore, requesting...
Acquired semaphore, requesting...
Acquired semaphore, requesting...
Acquired semaphore, requesting...
Acquired semaphore, requesting...
Finished requesting
Finished requesting
Acquired semaphore, requesting...
Acquired semaphore, requesting...
```

每次请求完成时，信号量都会被释放，这意味着等待信号量的阻塞任务可以开始。这意味着我们任何时候最多只有 10 个请求在运行，当一个请求完成时，我们可以启动一个新的请求。

这解决了同时运行过多请求的问题，但上面的代码是**突发性的**，意味着它有可能在同一时刻突发 10 个请求，从而在流量上造成潜在的峰值。如果我们担心调用 API 时的负载峰值，这可能不是我们想要的。如果你需要在每个时间单位内只突发一定数量的请求，你需要使用这种实现方式配合流量整形算法，例如“漏桶”或“令牌桶”。

### 11.3.1 有界信号量

信号量的一个方面是，调用`release`的次数可以多于调用`acquire`的次数。如果我们总是使用带有`async` `with`块的信号量，这是不可能的，因为每个`acquire`都会自动配对一个`release`。然而，如果我们处于需要更精细控制释放和获取机制的情况（例如，可能有一些分支代码，其中一个分支允许我们比另一个分支更早释放），我们可能会遇到问题。作为一个例子，让我们看看当一个正常的协程使用`async` `with`块获取和释放信号量，同时该协程正在执行时，另一个协程调用`release`会发生什么。

列表 11.8 释放多于获取

```
import asyncio
from asyncio import Semaphore

async def acquire(semaphore: Semaphore):
    print('Waiting to acquire')
    async with semaphore:
        print('Acquired')
        await asyncio.sleep(5)
    print('Releasing')

async def release(semaphore: Semaphore):
    print('Releasing as a one off!')
    semaphore.release()
    print('Released as a one off!')

async def main():
    semaphore = Semaphore(2)

    print("Acquiring twice, releasing three times...")
    await asyncio.gather(acquire(semaphore),
                         acquire(semaphore),
                         release(semaphore))

    print("Acquiring three times...")
    await asyncio.gather(acquire(semaphore),
                         acquire(semaphore),
                         acquire(semaphore))

asyncio.run(main())
```

在前面的列表中，我们创建了一个有两个许可证的`semaphore`。然后我们运行了两次`acquire`调用和一次`release`调用，这意味着我们将调用`release`三次。我们的第一次`acquire`调用似乎运行正常，给出了以下输出：

```
Acquiring twice, releasing three times...
Waiting to acquire
Acquired
Waiting to acquire
Acquired
Releasing as a one off!
Released as a one off!
Releasing
Releasing
```

然而，我们第二次调用，我们获取信号量三次，遇到了问题，我们一次性获取了三次锁！我们无意中增加了信号量可用的许可证数量：

```
Acquiring three times...
Waiting to acquire
Acquired
Waiting to acquire
Acquired
Waiting to acquire
Acquired
Releasing
Releasing
Releasing
```

为了处理这些类型的情况，asyncio 提供了`BoundedSemaphore`。这个信号量的行为与我们一直在使用的信号量完全一样，关键区别在于，如果我们调用`release`使得它改变可用的许可证数量，释放将抛出一个`ValueError`异常：“`BoundedSemaphore`释放次数过多”。让我们在下面的列表中查看一个非常简单的例子。

列表 11.9 有限信号量

```
import asyncio
from asyncio import BoundedSemaphore

async def main():
    semaphore = BoundedSemaphore(1)

    await semaphore.acquire()
    semaphore.release()
    semaphore.release()

asyncio.run(main())
```

当我们运行前面的代码列表时，我们第二次调用`release`将抛出一个`ValueError`，表明我们释放了信号量太多次。如果你将列表 11.8 中的代码更改为使用`BoundedSemaphore`而不是`Semaphore`，你也会看到类似的结果。如果你手动调用`acquire`和`release`，使得动态增加信号量可用的许可证数量将是一个错误，那么使用`BoundedSemaphore`是明智的，这样你将看到一个异常来警告你错误。

我们现在已经看到了如何使用信号量来限制并发，这在需要在我们应用程序中约束并发的情况下可能很有用。asyncio 同步原语不仅允许我们限制并发，还允许我们在发生某些事情时通知任务。接下来，让我们看看如何使用`Event`同步原语来完成这个操作。

## 11.4 使用事件通知任务

有时候，在我们继续之前，我们可能需要等待某些外部事件发生。我们可能需要等待缓冲区填满才能开始处理它，我们可能需要等待设备连接到我们的应用程序，或者我们可能需要等待某些初始化发生。我们可能还有多个任务等待处理可能尚未可用的数据。`Event`对象提供了一种机制，帮助我们处理我们想要空闲等待某个特定事件发生的情况。

在内部，`Event`类跟踪一个标志，表示事件是否已经发生。我们可以通过两个方法`set`和`clear`来控制这个标志。`set`方法将这个内部标志设置为`True`，并通知任何等待的人事件已经发生。`clear`方法将这个内部标志设置为`False`，现在任何等待事件的人都将阻塞。

使用这两种方法，我们可以管理内部状态，但如何阻塞直到事件发生？`Event` 类有一个名为 `wait` 的协程方法。当我们 `await` 这个协程时，它将阻塞，直到有人调用事件对象的 `set` 方法。一旦发生这种情况，任何额外的 `wait` 调用都不会阻塞，将立即返回。如果我们调用 `clear`，那么在调用 `set` 之后，`wait` 的调用将再次开始阻塞，直到我们再次调用 `set`。

让我们创建一个示例来观察事件的实际操作。我们将假装有两个任务依赖于某些事件的发生。我们将让这些任务等待并空闲，直到我们触发事件。

列表 11.10 事件基础

```
import asyncio
import functools
from asyncio import Event

def trigger_event(event: Event):
    event.set()

async def do_work_on_event(event: Event):
    print('Waiting for event...')
    await event.wait()                             ❶
    print('Performing work!')
    await asyncio.sleep(1)                         ❷
    print('Finished work!')
    event.clear()                                  ❸

async def main():
    event = asyncio.Event()
    asyncio.get_running_loop().call_later(5.0, functools.partial(trigger_event, event))      ❹
    await asyncio.gather(do_work_on_event(event), do_work_on_event(event))

asyncio.run(main())
```

❶ 等待事件发生。

❷ 一旦事件发生，`wait` 将不再阻塞，我们可以进行工作。

❸ 重置事件，以便未来对 wait 的调用将阻塞。

❹ 在未来 5 秒后触发事件。

在前面的列表中，我们创建了一个协程方法 `do_work_on_event`，这个协程接受一个事件，首先调用它的 `wait` 协程。这将阻塞，直到有人调用事件的 `set` 方法来指示事件已发生。我们还创建了一个简单的方法 `trigger_event`，它设置一个给定的事件。在我们的主协程中，我们创建一个事件对象，并使用 `call_later` 在未来 5 秒后触发事件。然后我们两次调用 `do_work_on_event`，使用 `gather` 创建两个并发任务。我们将看到这两个 `do_work_on_event` 任务空闲 5 秒，直到我们触发事件，之后我们将看到它们执行工作，输出如下：

```
Waiting for event...
Waiting for event...
Triggering event!
Performing work!
Performing work!
Finished work!
Finished work!
```

这展示了基本概念；在事件上等待将阻塞一个或多个协程，直到我们触发事件，之后它们可以继续执行工作。接下来，让我们看看一个更贴近现实世界的例子。想象我们正在构建一个 API 来接受来自客户端的文件上传。由于网络延迟和缓冲，文件上传可能需要一些时间才能完成。有了这个限制，我们希望我们的 API 有一个协程来阻塞，直到文件完全上传。这个协程的调用者可以等待所有数据到来，并对其进行任何操作。

我们可以使用一个事件来完成这个任务。我们将有一个协程来监听上传的数据并将其存储在内部缓冲区中。一旦我们到达文件的末尾，我们将触发一个事件来指示上传已完成。然后我们将有一个协程方法来获取文件内容，它将等待事件被设置。一旦事件被设置，我们就可以返回完整的上传数据。让我们在名为 `FileUpload` 的类中创建这个 API：

列表 11.11 文件上传 API

```
import asyncio
from asyncio import StreamReader, StreamWriter

class FileUpload:
    def __init__(self,
                 reader: StreamReader,
                 writer: StreamWriter):
        self._reader = reader
        self._writer = writer
        self._finished_event = asyncio.Event()
        self._buffer = b''
        self._upload_task = None

    def listen_for_uploads(self):
        self._upload_task = asyncio.create_task(self._accept_upload())   ❶

    async def _accept_upload(self):
        while data := await self._reader.read(1024):
            self._buffer = self._buffer + data
        self._finished_event.set()
        self._writer.close()
        await self._writer.wait_closed()

    async def get_contents(self):                                        ❷
        await self._finished_event.wait()
        return self._buffer
```

❶ 创建一个任务来监听上传并将它追加到缓冲区。

❷ 阻塞直到完成事件被设置，然后返回缓冲区的内容。

现在让我们创建一个文件上传服务器来测试这个 API。假设在每次成功上传后，我们想要将内容输出到标准输出。当客户端连接时，我们将创建一个 `FileUpload` 对象并调用 `listen_for_uploads`。然后，我们将创建一个单独的任务，等待 `get_contents` 的结果。

列表 11.12 在文件上传服务器中使用 API

```
import asyncio
from asyncio import StreamReader, StreamWriter
from chapter_11.listing_11_11 import FileUpload

class FileServer:

    def __init__(self, host: str, port: int):
        self.host = host
        self.port = port
        self.upload_event = asyncio.Event()

    async def start_server(self):
        server = await asyncio.start_server(self._client_connected,
                                            self.host,
                                            self.port)
        await server.serve_forever()

    async def dump_contents_on_complete(self, upload: FileUpload):
        file_contents = await upload.get_contents()
        print(file_contents)

    def _client_connected(self, reader: StreamReader, writer: StreamWriter):
        upload = FileUpload(reader, writer)
        upload.listen_for_uploads()
        asyncio.create_task(self.dump_contents_on_complete(upload))

async def main():
    server = FileServer('127.0.0.1', 9000)
    await server.start_server()

asyncio.run(main())
```

在前面的列表中，我们创建了一个 `FileServer` 类。每当一个客户端连接到我们的服务器时，我们都会创建一个 `FileUpload` 类的实例，该实例是我们之前列表中创建的，它开始监听来自连接客户端的上传。我们还并发地创建了一个 `dump_contents_on_complete` 协程的任务。这个任务在文件上传上调用 `get_contents` 协程（它只在上传完成后返回）并将文件打印到标准输出。

我们可以通过使用 `netcat` 来测试这个服务器。在你的文件系统中选择一个文件，并运行以下命令，将 `file` 替换为你选择的文件：

```
cat file | nc localhost 9000
```

你应该会看到你上传的任何文件在所有内容完全上传后打印到标准输出。

需要注意的一个缺点是，事件可能比你的协程能够响应它们的频率要高。假设我们正在使用单个事件唤醒多个任务，这是一种生产者-消费者工作流程。如果我们的所有工作进程长时间忙碌，事件可能会在我们工作时运行，而我们永远不会看到它。让我们创建一个示例来演示这一点。我们将创建两个工作进程，每个工作进程执行 5 秒钟的工作。我们还将创建一个每秒触发一个事件的任务，其速率超过了消费者能够处理的速度。

列表 11.13 一个工作进程落后于事件

```
import asyncio
from asyncio import Event
from contextlib import suppress

async def trigger_event_periodically(event: Event):
    while True:
        print('Triggering event!')
        event.set()
        await asyncio.sleep(1)

async def do_work_on_event(event: Event):
    while True:
        print('Waiting for event...')
        await event.wait()
        event.clear()
        print('Performing work!')
        await asyncio.sleep(5)
        print('Finished work!')

async def main():
    event = asyncio.Event()
    trigger = asyncio.wait_for(trigger_event_periodically(event), 5.0)

    with suppress(asyncio.TimeoutError):
        await asyncio.gather(do_work_on_event(event), do_work_on_event(event), trigger)

asyncio.run(main())
```

当我们运行前面的列表时，我们会看到事件被触发，我们的两个工作进程并发开始工作。与此同时，我们继续触发事件。由于我们的工作进程很忙，他们直到完成工作并第二次调用 `event.wait()` 时才会看到我们的事件第二次被触发。如果你关心每次事件发生时都要做出响应，你需要使用排队机制，我们将在下一章中学习。

事件在需要当特定事件发生时发出警报时很有用，但如果我们需要等待事件的同时获得对共享资源（如数据库连接）的独占访问怎么办？条件可以帮助我们解决这些类型的流程。

## 11.5 条件

事件在发生某些简单通知时很有用，但更复杂的使用案例怎么办？想象一下，你需要访问一个需要事件锁的共享资源，在继续之前等待更复杂的事实集为真，或者只唤醒一定数量的任务而不是所有任务。在这些情况下，条件可能很有用。它们是我们迄今为止遇到的最复杂的同步原语，因此，你很可能不会经常使用它们。

*条件* 结合了锁和事件的方面，成为一个同步原语，有效地封装了两种行为。我们首先获取条件的锁，给我们的协程提供对任何共享资源的独占访问，允许我们安全地更改所需的任何状态。然后，我们使用 `wait` 或 `wait_for` 协程等待特定事件的发生。这些协程释放锁并阻塞，直到事件发生，然后重新获取锁，给我们提供独占访问。

由于这有点令人困惑，让我们创建一个示例来理解如何使用条件。我们将创建两个工作任务，每个任务都尝试获取条件锁并等待事件通知。然后，经过几秒钟，我们将触发条件，这将唤醒两个工作任务，并允许它们进行工作。

列表 11.14 条件基础

```
import asyncio
from asyncio import Condition

async def do_work(condition: Condition):
    while True:
        print('Waiting for condition lock...')
        async with condition:                                              ❶
            print('Acquired lock, releasing and waiting for condition...')
            await condition.wait()                                         ❷
            print('Condition event fired, re-acquiring lock and doing work...')
            await asyncio.sleep(1)
        print('Work finished, lock released.')                             ❸

async def fire_event(condition: Condition):
    while True:
        await asyncio.sleep(5)
        print('About to notify, acquiring condition lock...')
        async with condition:
            print('Lock acquired, notifying all workers.')
            condition.notify_all()                                         ❹
        print('Notification finished, releasing lock.')

async def main():
    condition = Condition()

    asyncio.create_task(fire_event(condition))
    await asyncio.gather(do_work(condition), do_work(condition))

asyncio.run(main())
```

❶ 等待获取条件锁；一旦获取，释放锁。

❷ 等待事件触发；一旦触发，重新获取条件锁。

❸ 一旦退出 `async with` 块，释放条件锁。

❹ 通知所有任务事件已经发生。

在前面的代码示例中，我们创建了两个协程方法：`do_work` 和 `fire_event`。`do_work` 方法获取条件，这类似于获取锁，然后调用条件的 `wait` 协程方法。`wait` 协程方法将阻塞，直到有人调用条件的 `notify_all` 方法。

`fire_event` 协程方法稍微休眠一下，然后获取条件并调用 `notify_all` 方法，这将唤醒任何当前正在等待条件的任务。然后，在我们的主协程中创建一个 `fire_event` 任务和两个 `do_work` 任务，并发运行它们。运行此代码时，如果应用程序运行，你会看到以下重复：

```
Worker 1: waiting for condition lock...
Worker 1: acquired lock, releasing and waiting for condition...
Worker 2: waiting for condition lock...
Worker 2: acquired lock, releasing and waiting for condition...
fire_event: about to notify, acquiring condition lock...
fire_event: Lock acquired, notifying all workers.
fire_event: Notification finished, releasing lock.
Worker 1: condition event fired, re-acquiring lock and doing work...
Worker 1: Work finished, lock released.
Worker 1: waiting for condition lock...
Worker 2: condition event fired, re-acquiring lock and doing work...
Worker 2: Work finished, lock released.
Worker 2: waiting for condition lock...
Worker 1: acquired lock, releasing and waiting for condition...
Worker 2: acquired lock, releasing and waiting for condition...
```

你会注意到两个工作线程立即开始，并阻塞等待 `fire_` `event` 协程调用 `notify_all`。一旦 `fire_event` 调用 `notify_all`，工作任务就会醒来，然后继续执行它们的工作。

条件有一个额外的协程方法称为 `wait_for`。与阻塞直到有人通知条件不同，`wait_for` 接受一个谓词（一个无参数的函数，返回一个 `Boolean`），并将阻塞直到该谓词返回 `True`。当有共享资源且某些协程依赖于某些状态变为真时，这非常有用。

例如，让我们假设我们正在创建一个包装数据库连接并运行查询的类。我们首先有一个底层连接，它不能同时运行多个查询，并且在有人尝试运行查询之前，数据库连接可能尚未初始化。共享资源和我们需要阻塞的事件的组合为我们提供了使用 `Condition` 的正确条件。让我们通过模拟一个模拟数据库连接类来做到这一点。这个类将运行查询，但只有在正确初始化连接后才会这样做。然后，我们将使用这个模拟连接类在完成初始化连接之前尝试并发运行两个查询。

列表 11.15 使用条件等待特定状态

```
import asyncio
from enum import Enum

class ConnectionState(Enum):
    WAIT_INIT = 0
    INITIALIZING = 1
    INITIALIZED = 2

class Connection:

    def __init__(self):
        self._state = ConnectionState.WAIT_INIT
        self._condition = asyncio.Condition()

    async def initialize(self):
        await self._change_state(ConnectionState.INITIALIZING)
        print('initialize: Initializing connection...')
        await asyncio.sleep(3)  # simulate connection startup time
        print('initialize: Finished initializing connection')
        await self._change_state(ConnectionState.INITIALIZED)

    async def execute(self, query: str):
        async with self._condition:
            print('execute: Waiting for connection to initialize')
            await self._condition.wait_for(self._is_initialized)
            print(f'execute: Running {query}!!!')
            await asyncio.sleep(3)  # simulate a long query

    async def _change_state(self, state: ConnectionState):
        async with self._condition:
            print(f'change_state: State changing from {self._state} to {state}')
            self._state = state
            self._condition.notify_all()

    def _is_initialized(self):
        if self._state is not ConnectionState.INITIALIZED:
            print(f'_is_initialized: Connection not finished initializing, state is {self._state}')
            return False
        print(f'_is_initialized: Connection is initialized!')
        return True
async def main():
    connection = Connection()
    query_one = asyncio.create_task(connection.execute('select * from table'))
    query_two = asyncio.create_task(connection.execute('select * from other_table'))
    asyncio.create_task(connection.initialize())
    await query_one
    await query_two

asyncio.run(main())
```

在前面的列表中，我们创建了一个包含条件对象并跟踪内部状态的连接类，我们将该状态初始化为 `WAIT_INIT`，表示我们正在等待初始化发生。我们还在 `Connection` 类上创建了一些方法。第一个是 `initialize`，它模拟创建数据库连接。该方法在首次调用时通过调用 `_` `change_state` 方法将状态设置为 `INITIALIZING`，然后在连接初始化后，将状态设置为 `INITIALIZED`。在 `_` `change_state` 方法内部，我们设置内部状态，然后调用条件的 `notify_all` 方法。这将唤醒任何正在等待条件的任务。

在我们的 `execute` 方法中，我们在 `async` `with` 块中获取条件对象，然后调用 `wait_for` 并带有检查状态是否为 `INITIALIZED` 的谓词。这将阻塞，直到我们的数据库连接完全初始化，从而防止我们在连接存在之前意外发出查询。然后，在我们的主协程中，我们创建一个连接类并创建两个运行查询的任务，然后是一个初始化连接的任务。运行此代码，您将看到以下输出，表明我们的查询在运行查询之前正确地等待初始化任务完成：

```
execute: Waiting for connection to initialize
_is_initialized: Connection not finished initializing, state is ConnectionState.WAIT_INIT
execute: Waiting for connection to initialize
_is_initialized: Connection not finished initializing, state is ConnectionState.WAIT_INIT
change_state: State changing from ConnectionState.WAIT_INIT to ConnectionState.INITIALIZING
initialize: Initializing connection...
_is_initialized: Connection not finished initializing, state is ConnectionState.INITIALIZING
_is_initialized: Connection not finished initializing, state is ConnectionState.INITIALIZING
initialize: Finished initializing connection
change_state: State changing from ConnectionState.INITIALIZING to ConnectionState.INITIALIZED
_is_initialized: Connection is initialized!
execute: Running select * from table!!!
_is_initialized: Connection is initialized!
execute: Running select * from other_table!!!
```

在我们需要访问共享资源并且需要在工作之前通知我们有关状态的场景中，条件非常有用。这是一个相对复杂的用例，因此您不太可能在 asyncio 代码中遇到或需要条件。

## 摘要

+   我们已经了解了单线程并发错误以及它们与多线程和进程池中的并发错误的区别。

+   我们知道如何使用 asyncio 锁来防止并发错误并同步协程。由于 asyncio 的单线程特性，这种情况较少发生，但在共享状态可能在 `await` 期间发生变化时，有时可能需要它们。

+   我们已经学会了如何使用信号量来控制对有限资源的访问并限制并发性，这在流量整形中可能很有用。

+   我们知道如何使用事件在发生某些事情时触发操作，例如初始化或唤醒工作任务。

+   我们知道如何使用条件来等待一个动作，并且由于一个动作，我们可以访问共享资源。
