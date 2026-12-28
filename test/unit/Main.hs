-- | Unit tests. No cluster, no SLURM: @stack test@. Only 'TaskFilesTest',
-- 'ComputeValueTest', 'WriteFileAtomicTest', 'StoreFileTest', 'FileUsagesTest',
-- 'DeleteFilesTest' and 'FileCopiesTest' touch the filesystem, in a temporary
-- directory.
module Main where

import Hyperion.Scheduler.Test.ComputeValueTest     qualified as ComputeValueTest
import Hyperion.Scheduler.Test.CpuPlacementTest     qualified as CpuPlacementTest
import Hyperion.Scheduler.Test.DeleteFilesTest      qualified as DeleteFilesTest
import Hyperion.Scheduler.Test.EstimateTest         qualified as EstimateTest
import Hyperion.Scheduler.Test.FileCopiesTest       qualified as FileCopiesTest
import Hyperion.Scheduler.Test.FileUsagesTest       qualified as FileUsagesTest
import Hyperion.Scheduler.Test.InputSummaryTest     qualified as InputSummaryTest
import Hyperion.Scheduler.Test.JsonTextTest         qualified as JsonTextTest
import Hyperion.Scheduler.Test.LocalProcessesTest   qualified as LocalProcessesTest
import Hyperion.Scheduler.Test.RemoteServiceTest    qualified as RemoteServiceTest
import Hyperion.Scheduler.Test.RunUntilTest         qualified as RunUntilTest
import Hyperion.Scheduler.Test.SharedTest           qualified as SharedTest
import Hyperion.Scheduler.Test.StallDetectorTest    qualified as StallDetectorTest
import Hyperion.Scheduler.Test.StorageStrategyTest  qualified as StorageStrategyTest
import Hyperion.Scheduler.Test.StoreFileTest        qualified as StoreFileTest
import Hyperion.Scheduler.Test.TakeTaskTest         qualified as TakeTaskTest
import Hyperion.Scheduler.Test.TaskChainTest        qualified as TaskChainTest
import Hyperion.Scheduler.Test.TaskDistributionTest qualified as TaskDistributionTest
import Hyperion.Scheduler.Test.TaskFilesTest        qualified as TaskFilesTest
import Hyperion.Scheduler.Test.TaskMapTest          qualified as TaskMapTest
import Hyperion.Scheduler.Test.TaskPriorityTest     qualified as TaskPriorityTest
import Hyperion.Scheduler.Test.WorkerPoolTest       qualified as WorkerPoolTest
import Hyperion.Scheduler.Test.WriteFileAtomicTest  qualified as WriteFileAtomicTest

main :: IO ()
main = do
  TaskChainTest.runTest
  TaskMapTest.runTest
  TaskPriorityTest.runTest
  EstimateTest.runTest
  InputSummaryTest.runTest
  JsonTextTest.runTest
  TaskFilesTest.runTest
  ComputeValueTest.runTest
  WriteFileAtomicTest.runTest
  StoreFileTest.runTest
  StorageStrategyTest.runTest
  RunUntilTest.runTest
  FileUsagesTest.runTest
  DeleteFilesTest.runTest
  FileCopiesTest.runTest
  CpuPlacementTest.runTest
  WorkerPoolTest.runTest
  SharedTest.runTest
  RemoteServiceTest.runTest
  LocalProcessesTest.runTest
  TaskDistributionTest.runTest
  StallDetectorTest.runTest
  TakeTaskTest.runTest
