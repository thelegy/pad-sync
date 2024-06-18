{-# LANGUAGE OverloadedLists #-}

module PadSync (main) where

import Data.Aeson (ToJSON(..), FromJSON(..), throwDecodeStrict)
import Data.ByteString qualified as BS
import Data.ByteString.Lazy qualified as BSL
import Data.Map.Strict (Map)
import Data.Map.Strict qualified as Map
import Data.Text (Text)
import Data.Text qualified as T
import Data.Text.Encoding qualified as T
import GHC.Records (HasField (..))
import Network.HTTP.Client as HTTP
import Network.HTTP.Client.TLS as HTTP
import Network.Wai.Handler.Warp
import Quasar
import Quasar.Exceptions (FailedToAttachResource)
import Quasar.Observable.Core
import Quasar.Observable.List (ObservableList, ObservableListVar)
import Quasar.Observable.List qualified as ObservableList
import Quasar.Observable.Map (ObservableMap, ObservableMapVar)
import Quasar.Observable.Map qualified as ObservableMap
import Quasar.Prelude
import Quasar.Timer (newDelay, TimerCancelled)
import Quasar.Web
import Quasar.Web.Server (toWaiApplication)
import System.Directory (createDirectoryIfMissing, listDirectory, setCurrentDirectory, doesFileExist)
import System.Exit (ExitCode (..))
import System.IO qualified as IO
import System.Process.Typed qualified as P
import Text.Interpolation.Nyan (int, rmode')
import Text.Regex.TDFA qualified as Regex
import Text.Regex.TDFA.Text qualified as Regex

class ObservableShow a where
  showO :: a -> Observable NoLoad '[] Text

data Regex = Regex Text Regex.Regex

instance Show Regex where
  show (Regex text _) = T.unpack text

instance ToJSON Regex where
  toJSON (Regex text _) = toJSON text

instance FromJSON Regex where
  parseJSON value = do
    str <- parseJSON value
    regex <- Regex.makeRegexM str
    pure $ Regex str regex

makeRegex :: Text -> Maybe Regex
makeRegex regex = Regex regex <$> Regex.makeRegexM regex

data Link = Link
  { link :: Text,
    refCount :: TVar Word64
  }

instance Show Link where
  show link = T.unpack link.link

newtype LinkStorage = LinkStorage (ObservableMapVar Text Link)

deriving newtype instance ToObservableT NoLoad '[] (Map Text) Link LinkStorage

newLinkStorageIO :: (MonadIO m) => m LinkStorage
newLinkStorageIO = LinkStorage <$> ObservableMap.newVarIO mempty

toLinkKey :: Text -> Text
toLinkKey link =
  case T.stripPrefix "https://" link of
    Just suffix -> suffix
    Nothing -> fromMaybe link (T.stripPrefix "http://" link)

registerLinks :: LinkStorage -> ObservableList.ObservableList NoLoad '[] Text -> QuasarSTMc NoRetry '[FailedToAttachResource] Disposer
registerLinks (LinkStorage linkStorage) links = do
  scope <- newResourceScope
  runQuasarSTMc @NoRetry @'[FailedToAttachResource] scope do
    collectResource =<< liftSTMc (ObservableList.attachForEach (add scope) remove links)
  pure $ getDisposer scope
  where
    add :: Quasar -> Text -> STMc NoRetry '[] ()
    add quasar linkText = runQuasarSTMc @NoRetry @'[] quasar do
      let linkKey = toLinkKey linkText
      ObservableMap.readVar linkStorage >>= \x -> case Map.lookup linkKey x of
        Just link -> modifyTVar link.refCount succ
        Nothing -> do
          refCount <- newTVar 1
          ObservableMap.insertVar linkStorage linkKey Link {
            link = linkText,
            refCount
          }
      pure ()
    remove :: () -> STMc NoRetry '[] ()
    remove = undefined

data PlatformSpec = PlatformSpec {
  name :: Text,
  regex :: Regex
  } deriving stock (Generic, Show)

instance ToJSON PlatformSpec
instance FromJSON PlatformSpec

data Platform = Platform {
  name :: Text,
  regex :: Regex,
  links :: ObservableMap NoLoad '[] Text Link
  }

instance ObservableShow Platform where
  showO Platform {name, regex, links} =
    [int|m|
      #{pure name}
      :
      #{pure $ show $ regex}
      :
      #{show <$> evaluateObservable (ObservableMap.values links)}
    |]

type PlatformStorage = ObservableMap NoLoad '[] Text Platform

deriving newtype instance ToObservableT NoLoad '[] (Map Text) Platform PlatformStorage

newPlatformStorage :: LinkStorage -> ObservableList NoLoad '[] PlatformSpec -> QuasarSTMc NoRetry '[FailedToAttachResource] PlatformStorage
newPlatformStorage linkStorage specs = go =<< ObservableMap.newVar mempty
  where
  go :: ObservableMapVar Text (Platform, Disposer) -> QuasarSTMc NoRetry '[FailedToAttachResource] PlatformStorage
  go var = do
    quasar <- askQuasar
    collectResource =<< liftSTMc (ObservableList.attachForEach (addPlatform quasar) removePlatform specs)
    pure $ fst <$> ObservableMap.toObservableMap var
    where
      addPlatform :: Quasar -> PlatformSpec -> STMc NoRetry '[] Text
      addPlatform quasar spec = do
        let links = ObservableMap.filterWithKey (\key _ -> regexMatches key spec.regex) (ObservableMap.toObservableMap linkStorage)
        disposer <- getDisposer <$> unmanagedAsyncSTM quasar.exceptionSink do
          traceIO "test"
          pure () -- TODO
        tryAttachResource quasar.resourceManager disposer
        let platform = Platform {name=spec.name, regex=spec.regex, links}
        ObservableMap.insertVar var spec.name (platform, disposer)
        pure spec.name
      removePlatform :: Text -> STMc NoRetry '[] ()
      removePlatform name = undefined

-- | Links not handled by one of the platforms
otherLinks :: PlatformStorage -> LinkStorage -> ObservableMap NoLoad '[] Text Link
otherLinks platformsO linkStorage = do
  ObservableMap.bindObservable (evaluateObservable platformsO) \platforms -> do
    let platformRegexes = (\x -> x.regex) <$> toList platforms
    let links = ObservableMap.toObservableMap linkStorage
    ObservableMap.filterWithKey (\key _ -> not $ any (regexMatches key) platformRegexes) links

regexMatches :: Text -> Regex -> Bool
regexMatches x (Regex _ regex) = either (const False) isJust (Regex.execute regex x)

newtype Process = Process (Async (ExitCode, BSL.ByteString, BSL.ByteString))

deriving newtype instance ToFuture '[AsyncException, AsyncDisposed] (ExitCode, BSL.ByteString, BSL.ByteString) Process

instance HasField "exitCode" Process (Future '[AsyncException, AsyncDisposed] ExitCode) where
  getField (Process proc) = do
    (exitCode, _stdout, _stderr) <- toFuture proc
    pure exitCode

instance HasField "stdout" Process (Future '[AsyncException, AsyncDisposed] BSL.ByteString) where
  getField (Process proc) = do
    (_exitCode, stdout, _stderr) <- toFuture proc
    pure stdout

instance HasField "stderr" Process (Future '[AsyncException, AsyncDisposed] BSL.ByteString) where
  getField (Process proc) = do
    (_exitCode, _stdout, stderr) <- toFuture proc
    pure stderr

runProcess :: P.ProcessConfig stdin () () -> QuasarIO Process
runProcess processSpec = do
  let processSpec1 = P.setStdout P.byteStringOutput processSpec
  let processSpec2 = P.setStderr P.byteStringOutput processSpec1
  Process <$> async do
    liftIO $ P.withProcessWait processSpec2 \proc -> do
      atomically do
        exitCode <- P.waitExitCodeSTM proc
        stdout <- P.getStdout proc
        stderr <- P.getStderr proc
        pure (exitCode, stdout, stderr)

git' :: Int -> [Text] -> QuasarIO (ExitCode, BSL.ByteString, BSL.ByteString)
git' timeout args = do
  timer <- newDelay (timeout * 1_000_000)
  process <- runProcess $ P.proc "git" (T.unpack <$> args)
  let
    timerFuture :: Future '[AsyncException, AsyncDisposed, TimerCancelled] ()
    timerFuture = relaxFuture (toFuture timer)
    processFuture :: Future '[AsyncException, AsyncDisposed, TimerCancelled] (ExitCode, BSL.ByteString, BSL.ByteString)
    processFuture = relaxFuture (toFuture process)
  atomicallyC (eitherFuture timerFuture processFuture) >>= await >>= \case
    Left () -> fail [int||git command timeouted (#{args})|]
    Right x@(_, stdout, stderr) -> do
      let stdoutText = T.decodeUtf8Lenient $ BSL.toStrict stdout
      let stderrText = T.decodeUtf8Lenient $ BSL.toStrict stderr
      let newline = "\n" :: Text
      logInfo [int|sn|
        [git #{intercalate " " args}]:
        #{T.strip (T.strip stdoutText <> newline <> T.strip stderrText)}
        |]
      pure x

git :: Int -> [Text] -> QuasarIO (BSL.ByteString, BSL.ByteString)
git timeout args = do
  (exitCode, stdout, stderr) <- git' timeout args
  case exitCode of
    ExitSuccess -> pure ()
    ExitFailure code -> do
      fail [int||git command exited with unclean exitCode: #{code} (#{args})|]
  pure (stdout, stderr)

processEtherpad :: Text -> IO ()
processEtherpad url = do
  manager <- HTTP.newTlsManager

  request <- parseRequest (T.unpack url <> "/export/txt")

  print request

  withResponse request manager \response -> do
    Right x <- T.decodeUtf8' <$> HTTP.responseBody response
    putStrLn (T.unpack x)


-- newSyncState :: QuasarIO SyncState
-- newSyncState = do
--   writeRequests <- newTVarIO []
--   pure SyncState {writeRequests}

importJSON :: FromJSON a => FilePath -> QuasarIO (Maybe a)
importJSON path = do
  liftIO (doesFileExist path) >>= \case
    False -> pure Nothing
    True -> Just <$> (throwDecodeStrict =<< liftIO (BS.readFile path))

data SyncState = SyncState {
  gitDir :: FilePath,

  platformSpecs :: ObservableListVar PlatformSpec,
  platforms :: PlatformStorage,

  links :: LinkStorage

  --writeRequests :: TVar [()]
  }

prepareGitRepo :: QuasarIO SyncState
prepareGitRepo = do
  let gitDir = "/tmp/koma-pad-archiv" :: FilePath
  let remote = "git@github.com:Die-KoMa/pad-archiv.git" :: Text
  let branch = "test" :: Text
  -- create and sync dir
  liftIO $ createDirectoryIfMissing True gitDir
  liftIO $ setCurrentDirectory gitDir
  git 10 ["init", "."]
  git' 10 ["remote", "remove", "origin"]
  git 10 ["remote", "add", "origin", remote]
  git 600 ["fetch", "origin"]
  git 30 ["switch", branch]
  git 30 ["reset", "--hard", "origin/" <> branch]

  platformSpecs <- atomicallyC . ObservableList.newVar . fromMaybe [] =<< importJSON "platforms.json"

  links <- newLinkStorageIO

  platforms <- quasarAtomicallyC $ liftQuasarSTMc $ newPlatformStorage links $ ObservableList.toObservableList platformSpecs

  pure SyncState {gitDir, platformSpecs, platforms, links}

handleGitRepo :: SyncState -> FilePath -> QuasarIO a
handleGitRepo syncState gitDir = do
  liftIO $ createDirectoryIfMissing True syncState.gitDir

  -- load data
  --traceShowIO =<< liftIO (listDirectory gitDir)

  forever do
    -- process writes
    () <- atomically do
      retry
    pure ()

main :: IO ()
main = runQuasarAndExit do
  root <- liftIO $ T.strip . T.pack <$> readFile "root.txt"

  syncState <- prepareGitRepo


  --Just regex <- pure $ makeRegex "^foo$"
  --void $ quasarAtomicallyC $ liftQuasarSTMc $ addPlatform syncState.platforms linkStorage "foobar" regex

  handleGitAsync <- async (handleGitRepo syncState "/tmp/koma-pad-archiv")

  -- liftIO $ print root

  -- liftIO $ processEtherpad root

  roots <- ObservableList.newVarIO [root]

  quasarAtomicallyC $ liftQuasarSTMc $ registerLinks syncState.links (ObservableList.toObservableList roots)

  let section name children = domElement "div" mempty (ObservableList.fromList [domElement "h2" mempty (ObservableList.fromList [textNode name]), domElement "ul" mempty children])

  let rootDiv =
        domElement
          "div"
          mempty
          ( ObservableList.fromList
              [ section "Platforms" ((\x -> textElement "li" mempty (showO x)) <$> ObservableMap.values syncState.platforms),
                section "Links" ((\x -> textElement "li" mempty (pure x.link)) <$> ObservableMap.values (ObservableMap.toObservableMap syncState.links)),
                section "Roots" ((\x -> textElement "li" mempty (pure x)) <$> ObservableList.toObservableList roots)
              ]
          )

  webAppAsync <- async (liftIO $ runSettings settings $ toWaiApplication rootDiv)

  await =<< atomicallyC (anyFuture [toFuture handleGitAsync, toFuture webAppAsync])

  where
    port :: Port
    port = 9013
    settings =
      setBeforeMainLoop (IO.hPutStrLn IO.stderr ("Listening on port " <> show port))
        $ setPort port defaultSettings
