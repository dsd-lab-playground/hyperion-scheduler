{-# LANGUAGE NumericUnderscores  #-}
{-# LANGUAGE OverloadedRecordDot #-}

-- | What a node loop, and a CPU slot of the node supervisor, need of
-- "Hyperion.Scheduler.RemoteUtil": a failure in a process of its own reaches the
-- node loop, such a process ends with it, and a message that a slot sends to
-- another node leaves no connection behind.
module Hyperion.Scheduler.Test.LocalProcessesTest (runTest) where

import Control.Concurrent                         (setNumCapabilities,
                                                   threadDelay)
import Control.Concurrent.MVar                    (newEmptyMVar, putMVar,
                                                   readMVar, takeMVar)
import Control.Distributed.Process                (Process, SendPort,
                                                   getProcessInfo, getSelfPid,
                                                   liftIO, newChan, receiveChan,
                                                   sendChan)
import Control.Distributed.Process.Internal.Types (LocalNode, localConnections,
                                                   withValidLocalState)
import Control.Distributed.Process.Node           (forkProcess, initRemoteTable,
                                                   newLocalNode, runProcess)
import Control.Exception                          (AssertionFailed (..),
                                                   ErrorCall (..), throwIO)
import Control.Monad                              (forM_, replicateM,
                                                   replicateM_, unless)
import Control.Monad.Catch                        (finally, try)
import Control.Monad.Reader                       (lift)
import Data.Accessor                              ((^.))
import Data.List                                  (isInfixOf)
import Data.Map.Strict                            qualified as Map
import Data.Maybe                                 (isNothing)
import Hyperion                                   (Job)
import Hyperion.Job                               (runJobLocal')
import Hyperion.Scheduler.RemoteUtil              (LocalProcessFailed (..),
                                                   endLinkedLocalJobs,
                                                   sendChanAndDisconnect,
                                                   spawnLinkedLocalJob,
                                                   spawnLocalJob,
                                                   waitUntilEnded)
import Network.Transport.TCP                      (createTransport,
                                                   defaultTCPAddr,
                                                   defaultTCPParameters)
import System.Timeout                             (timeout)

expect :: String -> Bool -> IO ()
expect label cond = do
  unless cond $ throwIO $ AssertionFailed $ "FAILED: " <> label
  putStrLn $ "ok: " <> label

-- | The error of a process that was started with 'spawnLinkedLocalJob', as the
-- one who started it gets it.
failureOfLinkedJob :: Job (Either LocalProcessFailed ())
failureOfLinkedJob = try $ do
  linked <- spawnLinkedLocalJob $ liftIO $ throwIO $ ErrorCall "the task failed"
  lift $ waitUntilEnded linked

-- | The error that reaches the one who started a process, when many processes
-- that this process has started fail at the same time.
failureOfManyTogether :: Job (Either LocalProcessFailed ())
failureOfManyTogether = try $ do
  parent <- spawnLinkedLocalJob $ do
    startVar <- liftIO newEmptyMVar
    replicateM_ 16 $ spawnLinkedLocalJob $ liftIO $ do
      readMVar startVar
      throwIO $ ErrorCall "the task failed"
    liftIO $ putMVar startVar ()
    liftIO $ threadDelay 60_000_000
  lift $ waitUntilEnded parent

-- | Whether 'endLinkedLocalJobs' ends a process, and the one who started it goes
-- on without an exception, though the process fails while it ends.
endsLinkedJob :: Job Bool
endsLinkedJob = do
  started <- liftIO newEmptyMVar
  linked <- spawnLinkedLocalJob $ liftIO $
    (putMVar started () >> threadDelay 60_000_000)
      `finally` throwIO (ErrorCall "the cleanup failed")
  liftIO $ takeMVar started
  lift $ endLinkedLocalJobs [linked]
  lift $ isNothing <$> getProcessInfo linked

-- | Returns only if a process that was started with 'spawnLinkedLocalJob' ends
-- when the one who started it has ended.
waitForLinkedJobToEnd :: Job ()
waitForLinkedJobToEnd = do
  started <- liftIO newEmptyMVar
  _ <- spawnLocalJob $ do
    _ <- spawnLinkedLocalJob $ do
      lift getSelfPid >>= liftIO . putMVar started
      liftIO $ threadDelay 60_000_000
    -- Not before the process has linked itself to this one.
    liftIO $ threadDelay 100_000
  linked <- liftIO $ takeMVar started
  lift $ waitUntilEnded linked

-- | The number of connections that a node has after one of its processes, which
-- goes on, sent one message on each of 10 ports of another node.
connectionsAfterSending :: (SendPort () -> () -> Process ()) -> IO Int
connectionsAfterSending sendOn = do
  sender <- newNode
  receiver <- newNode
  portsVar <- newEmptyMVar
  receivedVar <- newEmptyMVar
  _ <- forkProcess receiver $ do
    channels <- replicateM 10 newChan
    liftIO $ putMVar portsVar $ map fst channels
    mapM_ (receiveChan . snd) channels
    liftIO $ putMVar receivedVar ()
  countVar <- newEmptyMVar
  runProcess sender $ do
    ports <- liftIO $ takeMVar portsVar
    forM_ ports $ \port -> sendOn port ()
    liftIO $ do
      takeMVar receivedVar
      countConnections sender >>= putMVar countVar
  takeMVar countVar
  where
    countConnections :: LocalNode -> IO Int
    countConnections node = withValidLocalState node $ pure . Map.size . (^. localConnections)
    newNode = createTransport (defaultTCPAddr "127.0.0.1" "0") defaultTCPParameters
      >>= either throwIO (`newLocalNode` initRemoteTable)

runTest :: IO ()
runTest = do
  -- With one, processes that fail together hardly ever get in each other's way.
  setNumCapabilities 2
  jobs <- timeout 30_000_000 $ runJobLocal' $ do
    -- Many times: a failure that comes after the end of its process would be
    -- lost only now and then.
    failures <- replicateM 200 failureOfLinkedJob
    failuresOfMany <- replicateM 100 failureOfManyTogether
    waitForLinkedJobToEnd
    ended <- and <$> replicateM 100 endsLinkedJob
    pure (failures, failuresOfMany, ended)
  case jobs of
    Just (failures, failuresOfMany, ended) -> do
      expect "the error of a linked job reaches the one who waits for its end" $
        all isTaskFailure failures
      expect "a failure is passed on when many come at once" $
        all isTaskFailure failuresOfMany
      expect "a linked job that is ended is not a failure" ended
    Nothing -> throwIO $ AssertionFailed
      "FAILED: a linked job ends with the one who started it, and its error arrives"
  putStrLn "ok: a linked job ends with the one who started it"
  -- That sendChan keeps its connections is what sendChanAndDisconnect is for.
  kept <- connectionsAfterSending sendChan
  expect "sendChan leaves a connection for each port" $ kept >= 10
  left <- connectionsAfterSending sendChanAndDisconnect
  expect "sendChanAndDisconnect leaves none, and its messages arrive" $ left == kept - 10
  putStrLn "All local process tests passed."
  where
    isTaskFailure (Left (MkLocalProcessFailed _ message)) = "the task failed" `isInfixOf` message
    isTaskFailure (Right ())                              = False
