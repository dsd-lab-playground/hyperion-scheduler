{-# LANGUAGE NumericUnderscores  #-}
{-# LANGUAGE OverloadedRecordDot #-}

-- | What a node loop, and a CPU slot of the node supervisor, need of
-- "Hyperion.Scheduler.RemoteUtil": a failure in a process of its own reaches the
-- node loop, such a process ends with it, and a message that a slot sends to
-- another node leaves no connection behind.
module Hyperion.Scheduler.Test.LocalProcessesTest (runTest) where

import Control.Concurrent                         (getNumCapabilities,
                                                   setNumCapabilities,
                                                   threadDelay)
import Control.Concurrent.MVar                    (newEmptyMVar, putMVar,
                                                   readMVar, takeMVar)
import Control.Distributed.Process                (Process, SendPort,
                                                   getSelfPid, liftIO, newChan,
                                                   receiveChan, sendChan)
import Control.Distributed.Process.Internal.Types (LocalNode, localConnections,
                                                   withValidLocalState)
import Control.Distributed.Process.Node           (forkProcess, initRemoteTable,
                                                   newLocalNode, runProcess)
import Control.Exception                          (AssertionFailed (..),
                                                   ErrorCall (..), bracket,
                                                   throwIO)
import Control.Monad                              (forM_, replicateM,
                                                   replicateM_, unless)
import Control.Monad.Catch                        (try)
import Control.Monad.Reader                       (lift)
import Data.Accessor                              ((^.))
import Data.List                                  (isInfixOf)
import Data.Map.Strict                            qualified as Map
import Hyperion                                   (Job)
import Hyperion.Job                               (runJobLocal')
import Hyperion.Scheduler.RemoteUtil              (LocalProcessFailed (..),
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
  spawnLinkedLocalJob $ liftIO $ throwIO $ ErrorCall "the task failed"
  liftIO $ threadDelay 60_000_000

-- | The error that reaches the one who started a process, when many processes
-- that this process has started fail at the same time.
failureOfManyTogether :: Job (Either LocalProcessFailed ())
failureOfManyTogether = try $ do
  spawnLinkedLocalJob $ do
    startVar <- liftIO newEmptyMVar
    replicateM_ 16 $ spawnLinkedLocalJob $ liftIO $ do
      readMVar startVar
      throwIO $ ErrorCall "the task failed"
    liftIO $ putMVar startVar ()
    liftIO $ threadDelay 60_000_000
  liftIO $ threadDelay 60_000_000

-- | Returns only if a process that was started with 'spawnLinkedLocalJob' ends
-- when the one who started it has ended.
waitForLinkedJobToEnd :: Job ()
waitForLinkedJobToEnd = do
  started <- liftIO newEmptyMVar
  _ <- spawnLocalJob $ do
    spawnLinkedLocalJob $ do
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
  jobs <- bracket getNumCapabilities setNumCapabilities $ \_ -> do
    setNumCapabilities 2
    timeout 30_000_000 $ runJobLocal' $ do
      failure <- failureOfLinkedJob
      failuresOfMany <- replicateM 100 failureOfManyTogether
      waitForLinkedJobToEnd
      pure (failure, failuresOfMany)
  case jobs of
    Just (failure, failuresOfMany) -> do
      expect "the error of a linked job is thrown to the one who started it" $
        isTaskFailure failure
      expect "also when many fail at once" $ all isTaskFailure failuresOfMany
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
