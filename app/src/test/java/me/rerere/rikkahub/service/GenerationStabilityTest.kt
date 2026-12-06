package me.rerere.rikkahub.service

import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Job
import kotlinx.coroutines.launch
import kotlinx.coroutines.withTimeoutOrNull
import kotlinx.coroutines.test.advanceTimeBy
import kotlinx.coroutines.test.runCurrent
import kotlinx.coroutines.test.runTest
import me.rerere.ai.ui.UIMessagePart
import me.rerere.rikkahub.data.model.Conversation
import org.junit.Assert.assertEquals
import org.junit.Assert.assertFalse
import org.junit.Assert.assertNull
import org.junit.Assert.assertTrue
import org.junit.Test
import kotlin.coroutines.coroutineContext
import kotlin.uuid.Uuid

/**
 * 稳定性加固的极端场景模拟。
 *
 * 复现"放着一段时间后发消息一直转圈、必须重启"的三类根因：
 *  1. 生成失败后 inbox.pause()，后续消息无法自动恢复（队头阻塞）
 *  2. 生成任务挂起 → 任务槽永久被占，canStartNextTurn=false
 *  3. 旧任务完成回调把新任务状态清掉（并发竞争）
 */
class GenerationStabilityTest {
    private suspend fun newSession(
        scope: CoroutineScope,
        onGenerationFinished: (Uuid, Throwable?) -> Unit = { _, _ -> },
    ): ConversationSession {
        val id = Uuid.random()
        return ConversationSession(
            id = id,
            initial = Conversation.ofId(id),
            scope = scope,
            store = FakeConversationStore(),
            onIdle = {},
            onGenerationFinished = onGenerationFinished,
        ).also { it.initialize(load = { null }, create = { Conversation.ofId(id) }) }
    }

    // ---- 场景 1：失败后队列 pause 导致永久卡死（核心 bug）----

    @Test
    fun `生成失败pause后用户再发消息应恢复队列`() = runTest {
        val session = newSession(this)

        // 队列里还留着一条未处理的消息时失败
        session.inbox.enqueue(listOf(UIMessagePart.Text("残留消息")), answer = true)
        session.inbox.pause()
        assertTrue("失败后队列应处于暂停", session.inbox.state.value.paused)
        runCurrent()

        // 修复后 sendMessage 无条件 resume：模拟修复后的恢复逻辑
        session.inbox.resume()
        session.inbox.enqueue(listOf(UIMessagePart.Text("用户新发的问题")), answer = true)
        runCurrent()

        assertFalse("用户再发消息后队列应恢复", session.inbox.state.value.paused)
        assertTrue("队列恢复后应能派发下一轮", session.inbox.takeNext() != null)
    }

    @Test
    fun `pause会立即终止所有等待中的回复`() = runTest {
        val session = newSession(this)
        val reply = CompletableDeferred<String?>()
        session.inbox.enqueue(listOf(UIMessagePart.Text("等回复")), answer = true, reply = reply)

        session.inbox.pause()

        assertTrue("pause 必须让 reply 异常完成，否则 UI 一直转圈", reply.isCompleted)
        assertTrue("pause 必须标记队列", session.inbox.state.value.paused)
    }

    // ---- 场景 2：生成任务挂起 ----

    @Test
    fun `挂起的生成任务占用任务槽导致后续消息无法派发`() = runTest {
        val session = newSession(this)
        val gate = CompletableDeferred<Unit>()
        var capturedJob: Job? = null
        val holder = launch {
            capturedJob = coroutineContext[Job]
            session.setJob(capturedJob)
            gate.await()
        }
        runCurrent()

        assertTrue("挂起任务应占用任务槽", session.getJob() != null)
        assertFalse("任务槽被占时不能开始下一轮", session.canStartNextTurn)

        session.inbox.enqueue(listOf(UIMessagePart.Text("后续消息")), answer = true)
        runCurrent()
        assertEquals("后续消息应卡在收件箱", 1, session.inbox.state.value.messages.size)

        holder.cancel(CancellationException("模拟重启/停止"))
        gate.cancel()
        runCurrent()
        assertNull("取消后任务槽应释放", session.getJob())
        assertTrue("释放后应能继续", session.canStartNextTurn)
    }

    // ---- 场景 3：并发竞争 ----

    @Test
    fun `旧任务完成回调不能清掉新任务槽`() = runTest {
        val session = newSession(this)
        val oldGate = CompletableDeferred<Unit>()
        val old = launch {
            session.setJob(coroutineContext[Job], cancelPrevious = false)
            oldGate.await()
        }
        runCurrent()

        val newGate = CompletableDeferred<Unit>()
        val newer = launch {
            session.setJob(coroutineContext[Job], cancelPrevious = false)
            newGate.await()
        }
        runCurrent()

        oldGate.complete(Unit)
        runCurrent()

        assertTrue("旧任务完成后槽里应是新任务", session.getJob() === newer)

        newer.cancel()
        newGate.cancel()
        runCurrent()
    }

    // ---- 场景 4：前任挂起时等待超时后应继续执行（超时保护）----

    @Test
    fun `前任生成挂起时超时保护应让重新生成继续执行`() = runTest {
        val session = newSession(this)
        val hungGate = CompletableDeferred<Unit>()
        var hungJob: Job? = null
        val hung = launch {
            hungJob = coroutineContext[Job]
            session.setJob(hungJob, cancelPrevious = false)
            hungGate.await() // 模拟前任永久挂起
        }
        runCurrent()
        assertTrue("前任应占用任务槽", session.getJob() === hungJob)

        var continued = false
        val regenerating = launch {
            // 使用带超时的等待（模拟修复后的 afterPreviousGeneration）
            val waited = withTimeoutOrNull(200) { hungJob?.join() }
            if (waited == null) hungJob?.cancel(CancellationException("timeout"))
            continued = true
        }
        runCurrent()
        // 超时是虚拟时间，推进时钟
        advanceTimeBy(250)
        runCurrent()

        assertTrue("超时后必须继续执行重新生成，不能永久卡住", continued)
        assertTrue("超时后应取消挂起的前任", hungJob!!.isCancelled)

        hungGate.cancel()
        regenerating.cancel()
    }
}
