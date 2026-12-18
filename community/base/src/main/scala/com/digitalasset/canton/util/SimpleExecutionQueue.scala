// Copyright (c) 2026 Digital Asset (Switzerland) GmbH and/or its affiliates. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

package com.digitalasset.canton.util

import cats.data.EitherT
import com.digitalasset.canton.concurrent.DirectExecutionContext.directExecutionContext
import com.digitalasset.canton.concurrent.FutureSupervisor
import com.digitalasset.canton.config.ProcessingTimeout
import com.digitalasset.canton.discard.Implicits.*
import com.digitalasset.canton.error.FatalError
import com.digitalasset.canton.lifecycle.*
import com.digitalasset.canton.lifecycle.FutureUnlessShutdownImpl.*
import com.digitalasset.canton.lifecycle.UnlessShutdown.AbortedDueToShutdown
import com.digitalasset.canton.logging.pretty.{
  Pretty,
  PrettyPrintingCompanion,
  PrettyPrintingFromCompanion,
}
import com.digitalasset.canton.logging.{ErrorLoggingContext, NamedLoggerFactory, NamedLogging}
import com.digitalasset.canton.tracing.TraceContext
import com.digitalasset.canton.util.FailureMode.*
import com.digitalasset.canton.util.SimpleExecutionQueue.{QueueConfig, TaskCell}
import com.digitalasset.canton.util.Thereafter.syntax.*

import java.util.concurrent.atomic.AtomicReference
import scala.annotation.tailrec
import scala.concurrent.duration.Duration
import scala.concurrent.{ExecutionContext, Future}
import scala.util.{Failure, Success, Try}

/** Determines how the queue reacts to failures of previous tasks.
  */
sealed trait FailureMode extends Product with Serializable

object FailureMode {

  /** Causes the queue to crash the entire process if a task is scheduled after a previously failed
    * task.
    */
  case object CrashAfterFailure extends FailureMode

  /** Causes the queue to crash the entire process if a task is scheduled after a previously failed
    * task, but will continue to process tasks after a task has been aborted due to shutdown.
    */
  case object CrashAfterFailureContinueAfterAbort extends FailureMode

  /** Causes the queue to not process any further tasks after a previously failed task.
    */
  case object StopAfterFailure extends FailureMode

  /** Causes the queue to not process any further tasks after a previously failed task, but will
    * continue to process tasks after a task has been aborted due to shutdown.
    */
  case object StopAfterFailureContinueAfterAbort extends FailureMode

  /** The queue will continue the execution of tasks even if previous tasks had failed.
    */
  case object ContinueAfterFailure extends FailureMode
}

/** Functions executed with this class will only run when all previous calls have completed
  * executing. This can be used when async code should not be run concurrently.
  *
  * The default semantics is that a task is only executed if the previous tasks have completed
  * successfully, i.e., they did not fail nor was the task aborted due to shutdown.
  *
  * If the queue is shutdown, the tasks' execution is aborted due to shutdown too.
  *
  * @param name
  *   For logging purposes
  * @param logTaskTiming
  *   If true logs wait and run time for each of the tasks
  * @param failureMode
  *   How the queue handles the execution of tasks after a previous task had failed
  */
class SimpleExecutionQueue(
    private val name: String,
    futureSupervisor: FutureSupervisor,
    override val timeouts: ProcessingTimeout,
    override val loggerFactory: NamedLoggerFactory,
    private val logTaskTiming: Boolean,
    failureMode: FailureMode,
) extends PrettyPrintingFromCompanion
    with NamedLogging
    with FlagCloseableAsync {

  /** @param name
    *   For logging purposes
    * @param logTaskTiming
    *   If true, logs wait and run time for each of the tasks
    * @param crashOnFailure
    *   If true, crash when a task fails (because the queue is then stuck)
    */
  def this(
      name: String,
      futureSupervisor: FutureSupervisor,
      timeouts: ProcessingTimeout,
      loggerFactory: NamedLoggerFactory,
      logTaskTiming: Boolean = false,
      crashOnFailure: Boolean,
  ) = this(
    name,
    futureSupervisor,
    timeouts,
    loggerFactory,
    logTaskTiming,
    failureMode = if (crashOnFailure) CrashAfterFailure else StopAfterFailure,
  )

  private val queueConfig = QueueConfig(
    name,
    logTaskTiming,
    failureMode,
    futureSupervisor,
  )

  /** Will execute the given function after all previous executions have completed successfully and
    * return the future with the result of this execution.
    *
    * @param execution
    *   Task to be executed.
    * @param description
    *   Human-readable description of the task
    * @param forceRecoverOnFailure
    *   * If true, will schedule the next task even if the queue uses
    *   [[FailureMode.StopAfterFailure]]
    */
  def execute[A](
      execution: => Future[A],
      description: String,
      forceRecoverOnFailure: Boolean = false,
  )(implicit
      loggingContext: ErrorLoggingContext
  ): FutureUnlessShutdown[A] =
    genExecute(
      FutureUnlessShutdown.outcomeF(execution)(directExecutionContext),
      description,
      forceRecoverOnFailure = forceRecoverOnFailure,
    )

  /** @param execution
    *   Task to be executed.
    * @param description
    *   Human-readable task of the task
    * @param forceRecoverOnFailure
    *   * If true, will schedule the next task even if the queue uses
    *   [[FailureMode.StopAfterFailure]]
    */
  def executeE[A, B](
      execution: => EitherT[Future, A, B],
      description: String,
      forceRecoverOnFailure: Boolean = false,
  )(implicit loggingContext: ErrorLoggingContext): EitherT[FutureUnlessShutdown, A, B] =
    EitherT(execute(execution.value, description, forceRecoverOnFailure = forceRecoverOnFailure))

  /** @param execution
    *   Task to be executed.
    * @param description
    *   Human-readable task of the task
    * @param forceRecoverOnFailure
    *   If true, will schedule the next task even if the queue uses [[FailureMode.StopAfterFailure]]
    */
  def executeEUS[A, B](
      execution: => EitherT[FutureUnlessShutdown, A, B],
      description: String,
      forceRecoverOnFailure: Boolean = false,
  )(implicit loggingContext: ErrorLoggingContext): EitherT[FutureUnlessShutdown, A, B] =
    EitherT(executeUS(execution.value, description, forceRecoverOnFailure = forceRecoverOnFailure))

  /** @param execution
    *   Task to be executed.
    * @param description
    *   Human-readable task of the task
    * @param forceRecoverOnFailure
    *   * If true, will schedule the next task even if the queue uses
    *   [[FailureMode.StopAfterFailure]]
    */
  def executeUS[A](
      execution: => FutureUnlessShutdown[A],
      description: String,
      forceRecoverOnFailure: Boolean = false,
  )(implicit
      loggingContext: ErrorLoggingContext
  ): FutureUnlessShutdown[A] =
    genExecute(execution, description, forceRecoverOnFailure = forceRecoverOnFailure)

  private def genExecute[A](
      execution: => FutureUnlessShutdown[A],
      description: String,
      forceRecoverOnFailure: Boolean,
  )(implicit loggingContext: ErrorLoggingContext): FutureUnlessShutdown[A] = {
    val next = new TaskCell(queueConfig, description, forceRecoverOnFailure = forceRecoverOnFailure)
    val oldHead = queueHead.getAndSet(next) // linearization point
    next.chain(
      oldHead,
      // Only run the task when the queue is not shut down
      synchronizeWithClosingF(s"queued task: $description")(
        // Turn the action FutureUnlessShutdown[A] into Future[Try[UnlessShutdown[A]]].
        // This allows us to distinguish between the failure/shutdown of the queue or the task.
        execution
          .transformIntoSuccess(UnlessShutdown.Outcome(_))(directExecutionContext)
          .onShutdown(Success(UnlessShutdown.AbortedDueToShutdown))(directExecutionContext)
      )(
        directExecutionContext,
        loggingContext.traceContext,
      ),
    )
  }

  /** Returns a future that completes when all scheduled tasks up to now have completed or after a
    * shutdown has been initiated. Never fails.
    */
  def flush(): Future[Unit] =
    queueHead
      .get()
      .future
      .map(_ => ())(directExecutionContext)
      .onShutdown(())(directExecutionContext)
      .recover { exception =>
        logger.debug(s"Flush has failed, however returning success", exception)(
          TraceContext.empty
        )
      }(directExecutionContext)

  private val queueHead: AtomicReference[TaskCell] =
    new AtomicReference[TaskCell](TaskCell.sentinel(queueConfig))

  /** Check if any task is queued skipping the sentinel */
  def isEmpty: Boolean = queueHead.get().predecessor.isEmpty

  /** Check if at most one task is queued */
  def isAtMostOneTaskScheduled: Boolean = queueHead.get().predecessor.flatMap(_.predecessor).isEmpty

  /** slow and in-efficient queue size, to be used for inspection */
  def queueSize: Int = {
    @tailrec
    def go(cell: TaskCell, count: Int): Int = cell.predecessor match {
      case None => count
      case Some(predCell) => go(predCell, count + 1)
    }
    go(queueHead.get(), 0)
  }

  /** Returns a sequence of tasks' descriptions in this execution queue. The first entry refers to
    * the last known completed task, the others are running or queued.
    */
  def queued: Seq[String] = {
    @tailrec
    def go(cell: TaskCell, descriptions: List[String]): List[String] =
      cell.predecessor match {
        case None => s"${cell.description} (completed)" :: descriptions
        case Some(predCell) => go(predCell, cell.description :: descriptions)
      }
    go(queueHead.get(), List.empty[String])
  }

  override def prettyCompanion: PrettyPrintingCompanion[SimpleExecutionQueue] = SimpleExecutionQueue

  private def forceShutdownTasks(): Unit = {
    @tailrec
    def go(cell: TaskCell, nextTaskAfterRunningOne: Option[TaskCell]): Option[TaskCell] =
      // If the predecessor of the cell is completed, then cell is the running task, in which case we stop the recursion.
      // Indeed the predecessor of the running task is only set to None when the task has completed, so we need to
      // access the predecessor and check if it's done. There is a potential race because by the time we reach the supposed
      // first task after the running one and shut it down, it might already have started if the running task finished in the meantime.
      // This is fine though because tasks are wrapped in a performUnlessShutdown so the task will be `AbortedDueToShutdown` anyway
      // instead of actually start, so the race is benign.
      cell.predecessor match {
        case Some(predCell) if predCell.future.unwrap.isCompleted =>
          errorLoggingContext(TraceContext.empty).debug(
            s"${cell.description} is still running. It will be left running but all subsequent tasks will be aborted."
          )
          nextTaskAfterRunningOne
        case None =>
          errorLoggingContext(TraceContext.empty).debug(
            s"${cell.description} is about to complete. All subsequent tasks will be aborted."
          )
          nextTaskAfterRunningOne
        case Some(predCell) => go(predCell, Some(cell))
      }

    // Find the first task queued after the currently running one and shut it down, this will trigger a cascade and
    // `AbortDueToShutdown` all subsequent tasks
    go(queueHead.get(), None).foreach(_.shutdown())
  }

  override protected def closeAsync(): Seq[AsyncOrSyncCloseable] = {
    import TraceContext.Implicits.Empty.*
    Seq(
      AsyncCloseable(
        s"simple-exec-queue: $name",
        flush(),
        timeouts.shutdownProcessing,
        // In the event where the flush does not complete within the allocated timeout,
        // forcibly shutdown the remaining queued tasks, except the currently running one
        onTimeout = _ => forceShutdownTasks(),
      )
    )
  }
}

object SimpleExecutionQueue extends PrettyPrintingCompanion[SimpleExecutionQueue] {
  override protected val pretty: Pretty[SimpleExecutionQueue] = prettyOfClass(
    param("queued tasks", _.queued.map(_.unquoted))
  )

  private final case class QueueConfig(
      queueName: String,
      logTaskTiming: Boolean,
      failureMode: FailureMode,
      futureSupervisor: FutureSupervisor,
  )

  /** Implements the chaining of tasks and their descriptions. */
  private class TaskCell(
      private val queueConfig: QueueConfig,
      val description: String,
      val forceRecoverOnFailure: Boolean,
  )(implicit errorLoggingContext: ErrorLoggingContext) {

    import queueConfig.*

    /** Completes after all earlier tasks and this task have completed. The result of the executed
      * action will be captured by `Try[UnlessShutdown[Unit]]`. The promise failure/shutdown of the
      * promise itself only reflects the queue's failure/shutdown status.
      */
    private val completionPromise: PromiseUnlessShutdown[Try[UnlessShutdown[Unit]]] =
      PromiseUnlessShutdown.supervised[Try[UnlessShutdown[Unit]]](description, futureSupervisor)(
        errorLoggingContext
      )

    /** `null` if no predecessor has been chained. [[scala.Some$]]`(cell)` if the predecessor task
      * is `cell` and this task is queued or running. [[scala.None$]] if this task has been
      * completed.
      */
    private val predecessorCell: AtomicReference[Option[TaskCell]] =
      new AtomicReference[Option[TaskCell]]()

    private val taskCreationTime: Long = if (logTaskTiming) System.nanoTime() else 0L

    /** Chains this task cell after its predecessor `pred`. */
    /* The linearization point in the caller `genExecute` has already determined the sequencing of tasks
     * if they are enqueued concurrently. So it now suffices to make sure that this task's future executes after
     * `pred` (unless the previous task's future failed and `failureMode` is not ContinueAfterFailure) and that
     * we cut the chain to the predecessor thereafter.
     * Of the type `FutureUnlessShutdown[Try[UnlessShutdown[A]]]`, FutureUnlessShutdown reflects the queue's status,
     * and `Try[UnlessShutdown[A]]` is the outcome of `execution`.
     */
    @SuppressWarnings(Array("org.wartremover.warts.Null"))
    def chain[A](
        pred: TaskCell,
        execution: => FutureUnlessShutdown[Try[UnlessShutdown[A]]],
    )(implicit
        loggingContext: ErrorLoggingContext
    ): FutureUnlessShutdown[A] = {
      val succeed = predecessorCell.compareAndSet(null, Some(pred))
      ErrorUtil.requireState(succeed, s"Attempt to chain task $description several times.")(
        loggingContext
      )

      def runTask(): FutureUnlessShutdown[Try[UnlessShutdown[A]]] =
        if (logTaskTiming && loggingContext.logger.underlying.isDebugEnabled) {
          val startTime = System.nanoTime()
          val waitingDelay = Duration.fromNanos(startTime - taskCreationTime)
          loggingContext.debug(
            show"Running task ${description.singleQuoted} after waiting for $waitingDelay"
          )
          execution.transform { result =>
            val finishTime = System.nanoTime()
            val runningDuration = Duration.fromNanos(finishTime - startTime)
            val resultStr = result match {
              // failure of the queue itself
              case Failure(_exception) => "queue-failed"
              // shutdown of the queue itself
              case Success(UnlessShutdown.AbortedDueToShutdown) => "queue-shutdown"

              // task execution was successful
              case Success(UnlessShutdown.Outcome(Success(UnlessShutdown.Outcome(_result)))) =>
                "completed"
              // task execution has been shut down
              case Success(UnlessShutdown.Outcome(Success(AbortedDueToShutdown))) => "aborted"
              // task execution failed
              case Success(UnlessShutdown.Outcome(Failure(_exception))) => "failed"
            }
            loggingContext.debug(
              show"Task ${description.singleQuoted} finished as $resultStr after $runningDuration running time and $waitingDelay waiting time"
            )
            result
          }(directExecutionContext)
        } else {
          execution
        }

      def logNotRunningTask(isShutdown: Boolean): Unit = {
        def log(msg: String): Unit =
          if (isShutdown) loggingContext.debug(msg)
          else loggingContext.error(msg)
        val reason = if (isShutdown) "shutdown" else "failure"
        val primaryMessage =
          s"Task ${description.singleQuoted} will not run because of $reason of previous task"

        if (logTaskTiming) {
          val startTime = System.nanoTime()
          val waitingDelay = Duration.fromNanos(startTime - taskCreationTime)
          log(s"$primaryMessage after waiting for $waitingDelay")
        } else {
          log(primaryMessage)
        }
      }

      val chained = pred.future.transformWith {
        case Failure(exception) =>
          logNotRunningTask(isShutdown = false)
          FutureUnlessShutdown.failed(exception)

        case Success(UnlessShutdown.Outcome(executionResult)) =>
          executionResult match {
            case Success(UnlessShutdown.Outcome(_)) =>
              runTask()
            case Success(AbortedDueToShutdown) =>
              failureMode match {
                case CrashAfterFailure | StopAfterFailure =>
                  logNotRunningTask(isShutdown = true)
                  // Do not crash if a previous task was aborted due to shutdown even if the failure mode is CrashAfterFailure,
                  // because we might be in the middle of a coordinated shutdown and therefore
                  // we don't want to just sys.exit.
                  FutureUnlessShutdown.abortedDueToShutdown
                case CrashAfterFailureContinueAfterAbort | StopAfterFailureContinueAfterAbort |
                    ContinueAfterFailure =>
                  runTask()
              }
            case Failure(exception) =>
              failureMode match {
                case CrashAfterFailure | CrashAfterFailureContinueAfterAbort =>
                  logNotRunningTask(isShutdown = false)
                  val message =
                    s"Execution queue $queueName is stuck, task ${description.singleQuoted} will not run because of failure of previous task"
                  implicit val traceContext: TraceContext = loggingContext.traceContext
                  FatalError.exitOnFatalError(message, exception, loggingContext.logger)
                case StopAfterFailure | StopAfterFailureContinueAfterAbort =>
                  if (pred.forceRecoverOnFailure)
                    runTask()
                  else {
                    logNotRunningTask(isShutdown = false)
                    FutureUnlessShutdown.pure(Failure(exception))
                  }
                case ContinueAfterFailure =>
                  // this failureMode always runs the next task, independent of the previous task's failure
                  runTask()
              }
          }
        case Success(AbortedDueToShutdown) =>
          // If the queue is closed, do not run any further tasks even if `continueAfterFailure` is true
          logNotRunningTask(isShutdown = true)
          FutureUnlessShutdown.abortedDueToShutdown
      }(directExecutionContext)

      val completed = {
        implicit val ec: ExecutionContext = directExecutionContext
        // Cut the predecessor as we're now done.
        chained.thereafter(_ => predecessorCell.set(None))
      }
      completionPromise
        .completeWithUS(
          completed.map(_.map(_.map(_ => ())))(directExecutionContext)
        )
        .discard

      // In order to be able to manually shutdown a task using its completionPromise, we semantically "check" that
      // completionPromise hasn't already be completed with AbortedDueToShutdown, and if not we return the computation
      // result. Note that we need to be sure that completionPromise will be fulfilled when
      // 'completed' is, which is done just above
      completionPromise.futureUS.transformWith {
        case Success(AbortedDueToShutdown) => FutureUnlessShutdown.abortedDueToShutdown
        case _ =>
          completed
            .flatMap(tryUS => FutureUnlessShutdown(Future.fromTry(tryUS)))(directExecutionContext)
      }(directExecutionContext)
    }

    /** The returned future completes after this task has completed or a shutdown has occurred. If
      * the task is not supposed to run if an earlier task has failed or was shutdown, then this
      * task completes when all earlier tasks have completed without being actually run.
      */
    def future: FutureUnlessShutdown[Try[UnlessShutdown[Unit]]] = completionPromise.futureUS

    /** Returns the predecessor task's cell or [[scala.None$]] if this task has already been
      * completed.
      */
    def predecessor: Option[TaskCell] = {
      // Wait until the predecessor cell has been set.
      @SuppressWarnings(Array("org.wartremover.warts.Equals", "org.wartremover.warts.Null"))
      @tailrec def go(): Option[TaskCell] = {
        val pred = predecessorCell.get()
        if (pred eq null) go() else pred
      }
      go()
    }

    def shutdown(): Unit = {
      errorLoggingContext.warn(s"Forcibly completing $description with AbortedDueToShutdown")
      completionPromise.shutdown_()
    }
  }

  private object TaskCell {

    /** Sentinel task cell that is already completed. */
    def sentinel(queueConfig: QueueConfig): TaskCell = {
      // We don't care about the logging context here because the promise is already completed
      import TraceContext.Implicits.Empty.*
      val errorLoggingContext = ErrorLoggingContext.fromTracedLogger(NamedLogging.noopLogger)
      val cell = new TaskCell(queueConfig, "sentinel", forceRecoverOnFailure = false)(
        errorLoggingContext
      )
      cell.predecessorCell.set(None)
      cell.completionPromise.outcome_(Success(UnlessShutdown.Outcome(())))
      cell
    }
  }
}

/** Wrapper around [[SimpleExecutionQueue]] that only exposes handle-passing `execute*` methods.
  *
  * Each queued task receives an instance-scoped [[ExecutionHandle]] token when it starts running,
  * allowing guarded methods to enforce at compile time that they are called on this queue (see
  * [[StampedLockWithHandle]] for the same pattern on locks).
  *
  * @param name
  *   For logging purposes
  * @param logTaskTiming
  *   If true, logs wait and run time for each of the tasks
  * @param failureMode
  *   How the queue handles the execution of tasks after a previous task had failed
  */
final class SimpleExecutionQueueWithHandle(
    name: String,
    futureSupervisor: FutureSupervisor,
    override val timeouts: ProcessingTimeout,
    override val loggerFactory: NamedLoggerFactory,
    logTaskTiming: Boolean,
    failureMode: FailureMode,
) extends PrettyPrintingFromCompanion
    with NamedLogging
    with FlagCloseable {

  /** @param name
    *   For logging purposes
    * @param logTaskTiming
    *   If true, logs wait and run time for each of the tasks
    * @param crashOnFailure
    *   If true, crash when a task fails (because the queue is then stuck)
    */
  def this(
      name: String,
      futureSupervisor: FutureSupervisor,
      timeouts: ProcessingTimeout,
      loggerFactory: NamedLoggerFactory,
      logTaskTiming: Boolean = false,
      crashOnFailure: Boolean,
  ) = this(
    name,
    futureSupervisor,
    timeouts,
    loggerFactory,
    logTaskTiming,
    failureMode = if (crashOnFailure) CrashAfterFailure else StopAfterFailure,
  )

  private val queue = new SimpleExecutionQueue(
    name,
    futureSupervisor,
    timeouts,
    loggerFactory,
    logTaskTiming = logTaskTiming,
    failureMode = failureMode,
  )

  /** Capability token requiring callers at compile time to enter this specific queue (see
    * [[StampedLockWithHandle]] for the same pattern on locks).
    *
    * Acquire via `execute* { implicit handle => ... }` and require `(implicit handle:
    * queue.ExecutionHandle)` on internal helpers that must not be called outside the queue. Do not
    * return or store the handle outside the queued task.
    */
  final class ExecutionHandle private[SimpleExecutionQueueWithHandle] ()
  private val executionHandle = new ExecutionHandle()

  /** Executes the given task after all previous executions have completed successfully, passing
    * this queue's [[ExecutionHandle]], and returns the future with the result.
    *
    * @param execution
    *   Task to be executed
    * @param description
    *   Human-readable description of the task
    * @param forceRecoverOnFailure
    *   If true, will schedule the next task even if the queue uses [[FailureMode.StopAfterFailure]]
    */
  def execute[A](
      execution: ExecutionHandle => Future[A],
      description: String,
      forceRecoverOnFailure: Boolean = false,
  )(implicit
      loggingContext: ErrorLoggingContext
  ): FutureUnlessShutdown[A] =
    queue.execute(
      execution(executionHandle),
      description,
      forceRecoverOnFailure = forceRecoverOnFailure,
    )

  /** @param execution
    *   Task to be executed
    * @param description
    *   Human-readable description of the task
    * @param forceRecoverOnFailure
    *   If true, will schedule the next task even if the queue uses [[FailureMode.StopAfterFailure]]
    */
  def executeE[A, B](
      execution: ExecutionHandle => EitherT[Future, A, B],
      description: String,
      forceRecoverOnFailure: Boolean = false,
  )(implicit loggingContext: ErrorLoggingContext): EitherT[FutureUnlessShutdown, A, B] =
    queue.executeE(
      execution(executionHandle),
      description,
      forceRecoverOnFailure = forceRecoverOnFailure,
    )

  /** @param execution
    *   Task to be executed
    * @param description
    *   Human-readable description of the task
    * @param forceRecoverOnFailure
    *   If true, will schedule the next task even if the queue uses [[FailureMode.StopAfterFailure]]
    */
  def executeEUS[A, B](
      execution: ExecutionHandle => EitherT[FutureUnlessShutdown, A, B],
      description: String,
      forceRecoverOnFailure: Boolean = false,
  )(implicit loggingContext: ErrorLoggingContext): EitherT[FutureUnlessShutdown, A, B] =
    queue.executeEUS(
      execution(executionHandle),
      description,
      forceRecoverOnFailure = forceRecoverOnFailure,
    )

  /** @param execution
    *   Task to be executed
    * @param description
    *   Human-readable description of the task
    * @param forceRecoverOnFailure
    *   If true, will schedule the next task even if the queue uses [[FailureMode.StopAfterFailure]]
    */
  def executeUS[A](
      execution: ExecutionHandle => FutureUnlessShutdown[A],
      description: String,
      forceRecoverOnFailure: Boolean = false,
  )(implicit
      loggingContext: ErrorLoggingContext
  ): FutureUnlessShutdown[A] =
    queue.executeUS(
      execution(executionHandle),
      description,
      forceRecoverOnFailure = forceRecoverOnFailure,
    )

  /** Returns a future that completes when all scheduled tasks up to now have completed or after a
    * shutdown has been initiated. Never fails.
    */
  def flush(): Future[Unit] = queue.flush()

  /** Check if any task is queued skipping the sentinel. */
  def isEmpty: Boolean = queue.isEmpty

  /** Check if at most one task is queued. */
  def isAtMostOneTaskScheduled: Boolean = queue.isAtMostOneTaskScheduled

  /** Slow and inefficient queue size, to be used for inspection. */
  def queueSize: Int = queue.queueSize

  /** Returns a sequence of tasks' descriptions in this execution queue. The first entry refers to
    * the last known completed task, the others are running or queued.
    */
  def queued: Seq[String] = queue.queued

  override def prettyCompanion: PrettyPrintingCompanion[SimpleExecutionQueueWithHandle] =
    SimpleExecutionQueueWithHandle

  override protected def onClosed(): Unit = LifeCycle.close(queue)(logger)
}

object SimpleExecutionQueueWithHandle
    extends PrettyPrintingCompanion[SimpleExecutionQueueWithHandle] {
  override protected val pretty: Pretty[SimpleExecutionQueueWithHandle] = prettyOfClass(
    param("queued tasks", _.queued.map(_.unquoted))
  )
}
