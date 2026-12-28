-- | Exercise the supervisor's reservation lifetime with real process death,
-- cancellation and concurrent releases. Use noncontiguous IDs deliberately.
module Hyperion.Scheduler.Test.CpuPlacementTest (runTest) where

import Control.Concurrent              (forkFinally, killThread, newEmptyMVar,
                                        putMVar, readMVar, takeMVar)
import Control.Exception               (AssertionFailed (..), throwIO, try)
import Control.Monad                   (replicateM, replicateM_, unless)
import Data.Either                     (isLeft)
import Data.IntSet                     qualified as IntSet
import Hyperion.Scheduler.CpuPlacement qualified as Placement
import System.Exit                     (ExitCode (..))
import System.IO                       (hFlush, stdout)
import System.Posix.Process            (ProcessStatus (..), forkProcess,
                                        getProcessStatus)
import System.Posix.Signals            (sigKILL, signalProcess)
import System.Timeout                  (timeout)

expect :: String -> Bool -> IO ()
expect label ok = unless ok (throwIO (AssertionFailed label))

-- | Each failure must return precisely the original IDs.
runTest :: IO ()
runTest = do
  let small = IntSet.fromList [4, 9]
      large = IntSet.fromList [2, 5, 8, 12]
      allCpus = IntSet.union small large
  bad <- try @IOError (Placement.newPool [small, small])
  expect "overlapping groups accepted" (isLeft bad)
  pool <- Placement.newPool [large, small]
  let restored = do
        Placement.checkReturned pool
        Placement.withCpus pool 6 $ expect "pool changed" . (== allCpus)
  Placement.withCpus pool 2 $ \cpus -> do
    expect "not the smallest fitting group" (cpus == small)
    shortage <- try @IOError (Placement.withCpus pool 5 pure)
    expect "impossible request did not fail" (isLeft shortage)
    leak <- try @IOError (Placement.checkReturned pool)
    expect "lost CPUs not detected" (isLeft leak)
  failed <- try @IOError $ Placement.withCpus pool 5 $ \cpus -> do
    expect "split did not use largest free group first" (cpus == IntSet.insert 4 large)
    ioError (userError "task failure")
  expect "exception swallowed" (isLeft failed)
  restored
  death <- Placement.withCpus pool 4 $ \_ -> do
    blocked <- newEmptyMVar
    pid <- forkProcess (takeMVar blocked)
    signalProcess sigKILL pid
    getProcessStatus True False pid
  expect "worker survived" (death == Just (Terminated sigKILL False))
  restored
  entered <- newEmptyMVar
  cancelled <- newEmptyMVar
  blocked <- newEmptyMVar
  request <- forkFinally
    (Placement.withCpus pool 6 $ \_ -> putMVar entered () >> takeMVar blocked)
    (putMVar cancelled)
  takeMVar entered
  killThread request
  expect "request was not cancelled" . isLeft =<< takeMVar cancelled
  restored
  paired <- timeout 5_000_000 $ do
    release <- newEmptyMVar
    ready <- newEmptyMVar
    finished <- newEmptyMVar
    replicateM_ 2 $ forkFinally
      (Placement.withCpus pool 3 $ \cpus -> putMVar ready cpus >> readMVar release)
      (putMVar finished)
    masks <- replicateM 2 (takeMVar ready)
    expect "concurrent reservations overlap" (IntSet.unions masks == allCpus)
    putMVar release ()
    replicateM_ 2 $ takeMVar finished >>= either throwIO pure
  expect "concurrent release stalled" (paired == Just ())
  restored
  replicateM_ 10_000 $ Placement.withCpus pool 3 $ \_ -> pure ()
  restored
  putStrLn "ok: CPU reservation, exception, worker death, cancellation, simultaneous returns"
  testAffinity

-- Check a real submask and inheritance without changing the test process.
testAffinity :: IO ()
testAffinity = do
  result <- Placement.discover 1
  case result of
    Left reason -> putStrLn ("skipping Linux affinity test: " <> reason)
    Right pool -> do
      hFlush stdout
      before <- Placement.allowedCpus
      Placement.withCpus pool 1 $ \cpus -> do
        expect "mask outside allocation" (IntSet.size cpus == 1 && cpus `IntSet.isSubsetOf` before)
        pid <- forkProcess $ do
          Placement.bindWorker cpus
          child <- forkProcess $ do
            actual <- Placement.allowedCpus
            expect "child did not inherit mask" (actual == cpus)
          outcome <- getProcessStatus True False child
          expect "child failed" (outcome == Just (Exited ExitSuccess))
        outcome <- getProcessStatus True False pid
        expect "binding failed" (outcome == Just (Exited ExitSuccess))
      after <- Placement.allowedCpus
      expect "supervisor mask changed" (before == after)
      Placement.checkReturned pool
      putStrLn ("ok: worker and child affinity within " <> show before)
