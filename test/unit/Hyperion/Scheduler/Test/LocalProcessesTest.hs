{-# LANGUAGE NumericUnderscores  #-}
{-# LANGUAGE OverloadedRecordDot #-}

-- | What a node loop, and a CPU slot of the node supervisor, need of
-- "Hyperion.Scheduler.RemoteUtil": a failure in a process of its own reaches the
-- node loop, such a process ends with it, and a message that a slot sends to
-- another node leaves no connection behind.
module Hyperion.Scheduler.Test.LocalProcessesTest (runTest) where

import Control.Concurrent                         (threadDelay)
import Control.Concurrent.MVar                    (newEmptyMVar, putMVar,
                                                   takeMVar)
import Control.Distributed.Process                (Process, SendPort,
                                                   getSelfPid, liftIO, newChan,
                                                   receiveChan, sendChan)
import Control.Distributed.Process.Internal.Types (LocalNode, localConnections,
                                                   withValidLocalState)
import Control.Distributed.Process.Node           (forkProcess, initRemoteTable,
                                                   newLocalNode, runProcess)
import Control.Exception                          (AssertionFailed (..),
                                                   ErrorCall (..), throwIO)
import Control.Monad                              (forM_, replicateM, unless)
import Control.Monad.Catch                        (try)
import Control.Monad.Reader                       (lift)
import Data.Accessor                              ((^.))
import Data.List                                  (isInfixOf)
import Data.Map.Strict                            qualified as Map
import Hyperion                                   (Job)
import Hyperion.Job                               (runJobLocal')
import Hyperion.Scheduler.RemoteUtil              (AsyncFailedException (..),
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
failureOfLinkedJob :: Job (Either AsyncFailedException ())
failureOfLinkedJob = try $ do
  spawnLinkedLocalJob $ liftIO $ throwIO $ ErrorCall "the task failed"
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
  jobs <- timeout 30_000_000 $ runJobLocal' $ do
    failure <- failureOfLinkedJob
    waitForLinkedJobToEnd
    pure failure
  case jobs of
    Just (Left (AsyncFailedException _ message)) ->
      expect "the error of a linked job is thrown to the one who started it" $
        "the task failed" `isInfixOf` message
    Just (Right ()) -> throwIO $ AssertionFailed "FAILED: the error of a linked job was lost"
    Nothing -> throwIO $ AssertionFailed
      "FAILED: a linked job ends with the one who started it, and its error arrives"
  putStrLn "ok: a linked job ends with the one who started it"
  -- That sendChan keeps its connections is what sendChanAndDisconnect is for.
  kept <- connectionsAfterSending sendChan
  expect "sendChan leaves a connection for each port" $ kept >= 10
  left <- connectionsAfterSending sendChanAndDisconnect
  expect "sendChanAndDisconnect leaves none, and its messages arrive" $ left == kept - 10
  putStrLn "All local process tests passed."
