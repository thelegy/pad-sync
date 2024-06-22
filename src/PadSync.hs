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
import Data.Text.IO qualified as T
import Data.Time (UTCTime, zonedTimeToUTC)
import Data.Time.Format.ISO8601 (iso8601ParseM)
import GHC.Records (HasField (..))
import Network.HTTP.Client as HTTP
import Network.HTTP.Client.TLS as HTTP
import Network.Wai.Handler.Warp
import Quasar
import Quasar.Exceptions (FailedToAttachResource)
import Quasar.Observable.Core
import Quasar.Observable.Lift (liftObservableT)
import Quasar.Observable.List (ObservableList, ObservableListVar)
import Quasar.Observable.List qualified as ObservableList
import Quasar.Observable.Map (ObservableMap, ObservableMapVar)
import Quasar.Observable.Map qualified as ObservableMap
import Quasar.Observable.ObservableVar (ObservableVar)
import Quasar.Observable.ObservableVar qualified as ObservableVar
import Quasar.Observable.Set (ObservableSet)
import Quasar.Observable.Set qualified as ObservableSet
import Quasar.Prelude
import Quasar.Timer (newDelay, TimerCancelled)
import Quasar.Utils.TOnce
import Quasar.Web
import Quasar.Web.Server (toWaiApplication)
import System.Directory (createDirectoryIfMissing, listDirectory, setCurrentDirectory, doesFileExist)
import System.Exit (ExitCode (..))
import System.IO qualified as IO
import System.IO.Error (catchIOError, isDoesNotExistError)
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









class IsJob j where
  type JobRequest j :: Type
  type JobResponse j :: Type
  fulfillJob :: proxy j -> JobRequest j -> QuasarIO (JobResponse j)

type JobT :: Type -> Type
data JobT j = IsJob j => JobT (TOnce (JobRequest j) (JobResponse j))

performJobT :: forall j. IsJob j => JobT j -> QuasarIO ()
performJobT job = do
  let (JobT var) = job
  readTOnceIO var >>= \case
    Right _ -> traceIO "try to handle an already fulfilled job"
    Left request -> do
      response <- fulfillJob job request
      atomically $ finalizeTOnce var response

data Job = forall j. IsJob j => Job (JobT j)

runJob :: forall (j :: Type) m. (MonadIO m, MonadAwait m, IsJob j) => TQueue Job -> JobRequest j -> m (JobResponse j)
runJob queue request = do
  var <- newTOnceIO @m @(JobRequest j) @(JobResponse j) request
  atomicallyC $ writeTQueue queue $ Job (JobT var :: JobT j)
  await var

performJob :: Job -> QuasarIO ()
performJob (Job job) = performJobT job


data ImportPlatformJob
instance IsJob ImportPlatformJob where
  type JobRequest ImportPlatformJob = Text
  type JobResponse ImportPlatformJob = Map Text (Text, UTCTime)
  fulfillJob _ dir = do
    logDebug [int||-> ImportPlatformJob (#{dir})|]
    dirContent <- liftIO $ catchIOError
      (listDirectory (T.unpack dir))
      (\e -> if isDoesNotExistError e then pure mempty else throwIO e)
    logInfo . show $ dirContent
    Map.fromList . concat <$> forM dirContent \name -> do
      let path = [int||#{dir}/#{name}|]
      isFile <- liftIO $ doesFileExist path
      if isFile
        then do
          modTime <- gitModTime path
          content <- liftIO $ T.readFile path
          pure [(T.pack path, (content, modTime))]
        else pure []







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

registerLinks :: LinkStorage -> ObservableList NoLoad '[] Text -> QuasarSTMc NoRetry '[FailedToAttachResource] Disposer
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






type IsProvider :: Type -> Constraint
class IsProvider p where
  extractLinks :: p -> Text -> [Text]
  providerName :: p -> Text


data ProviderHedgedoc = ProviderHedgedoc
instance IsProvider ProviderHedgedoc where
  extractLinks ProviderHedgedoc _ = undefined
  providerName ProviderHedgedoc = "hedgedoc"


data ProviderEtherpad = ProviderEtherpad
instance IsProvider ProviderEtherpad where
  extractLinks ProviderEtherpad _ = undefined
  providerName ProviderEtherpad = "etherpad"


data Provider = forall p. IsProvider p => Provider p

instance Show Provider where
  show (Provider p) = T.unpack $ providerName p

instance IsProvider Provider where
  extractLinks (Provider p) = extractLinks p
  providerName (Provider p) = providerName p

instance ToJSON Provider where
  toJSON (Provider p) = toJSON (providerName p)

instance FromJSON Provider where
  parseJSON "etherpad" = pure $ Provider ProviderEtherpad
  parseJSON "hedgedoc" = pure $ Provider ProviderHedgedoc
  parseJSON value = do
    str :: Text <- parseJSON value
    fail [int||Failed to parse unknown provider #{str}|]


extractDocumentLinks :: Provider -> Document -> STMc NoRetry '[] (ObservableSet NoLoad '[] Text)
extractDocumentLinks provider document = do
  let links = extractLinks provider <$> documentContent document
  let linkSet = ObservableSet.bindObservable links ObservableSet.fromList
  ObservableSet.share $ convertReplaceToDelta linkSet
  where
    convertReplaceToDelta :: Ord v => ObservableSet l e v -> ObservableSet l e v
    convertReplaceToDelta = ObservableSet.union mempty -- hack






data Document = Document {
  contentVar :: ObservableVar NoLoad '[] Text,
  lastUpdateVar :: ObservableVar NoLoad '[] UTCTime
}

instance ObservableShow Document where
  showO document = do
    [int|m|
      #{documentLastUpdate document}
      #{documentContent document}
    |]

documentContent :: Document -> Observable NoLoad '[] Text
documentContent document = toObservable document.contentVar

documentLastUpdate :: Document -> Observable NoLoad '[] UTCTime
documentLastUpdate document = toObservable document.lastUpdateVar







data PlatformSpec = PlatformSpec {
  name :: Text,
  regex :: Regex,
  provider :: Provider
  } deriving stock (Generic, Show)

instance ToJSON PlatformSpec
instance FromJSON PlatformSpec

data Platform = Platform {
  name :: Text,
  regex :: Regex,
  documents :: ObservableMap Load '[] Text Document,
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

newPlatformStorage :: TQueue Job -> LinkStorage -> ObservableList NoLoad '[] PlatformSpec -> QuasarSTMc NoRetry '[FailedToAttachResource] PlatformStorage
newPlatformStorage jobQueue linkStorage specs = go =<< ObservableMap.newVar mempty
  where
  go :: ObservableMapVar Text (Platform, Disposer) -> QuasarSTMc NoRetry '[FailedToAttachResource] PlatformStorage
  go var = do
    quasar <- askQuasar
    collectResource =<< liftSTMc (ObservableList.attachForEach (addPlatform quasar) removePlatform specs)
    pure $ fst <$> ObservableMap.toObservableMap var
    where
      addPlatform :: Quasar -> PlatformSpec -> STMc NoRetry '[] Text
      addPlatform quasar spec = do
        let links =
              ObservableMap.filterWithKey
                (\key _ -> regexMatches key spec.regex)
                (ObservableMap.toObservableMap linkStorage)
        documentsPromise <- newPromise
        let documents =
              ObservableMap.bindObservable
                (toObservable (toFuture documentsPromise))
                (ObservableMap.ObservableMap . liftObservableT . toObservableT)
        disposer <- getDisposer <$> unmanagedAsyncSTM quasar.exceptionSink do
          initialDocuments <- runJob @ImportPlatformJob jobQueue spec.name >>= mapM \(content, modTime) -> do
            contentVar <- ObservableVar.newObservableVarIO content
            lastUpdateVar <- ObservableVar.newObservableVarIO modTime
            pure Document {contentVar, lastUpdateVar}
          logInfo $ "job done: " -- <> show x
          fulfillPromiseIO documentsPromise =<< ObservableMap.newVarIO initialDocuments
          pure () -- TODO
        tryAttachResource quasar.resourceManager disposer
        let platform = Platform {name=spec.name, regex=spec.regex, documents, links}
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


gitModTime :: FilePath -> QuasarIO UTCTime
gitModTime path = do
  (stdout, _) <- git 10 ["log", "-1", "--pretty=%cI", T.pack path]
  case T.decodeUtf8' $ BSL.toStrict stdout of
    Left e -> throwC e
    Right str -> do
      zonedTimeToUTC <$> iso8601ParseM (T.unpack $ T.strip str)

processEtherpad :: Text -> IO ()
processEtherpad url = do
  manager <- HTTP.newTlsManager

  request <- parseRequest (T.unpack url <> "/export/txt")

  print request

  withResponse request manager \response -> do
    Right x <- T.decodeUtf8' <$> HTTP.responseBody response
    putStrLn (T.unpack x)

importJSON :: FromJSON a => FilePath -> QuasarIO (Maybe a)
importJSON path = do
  liftIO (doesFileExist path) >>= \case
    False -> pure Nothing
    True -> Just <$> (throwDecodeStrict =<< liftIO (BS.readFile path))

data SyncState = SyncState {
  gitDir :: FilePath,

  jobQueue :: TQueue Job,

  roots :: ObservableListVar Text,

  platformSpecs :: ObservableListVar PlatformSpec,
  platforms :: PlatformStorage,

  links :: LinkStorage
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

  jobQueue <- newTQueueIO

  roots <- ObservableList.newVarIO . fromMaybe [] =<< importJSON "roots.json"
  platformSpecs <- ObservableList.newVarIO . fromMaybe [] =<< importJSON "platforms.json"

  links <- newLinkStorageIO

  platforms <- quasarAtomicallyC $ liftQuasarSTMc $ newPlatformStorage jobQueue links $ ObservableList.toObservableList platformSpecs

  quasarAtomicallyC $ liftQuasarSTMc $ registerLinks links (ObservableList.toObservableList roots)

  pure SyncState {gitDir, jobQueue, roots, platformSpecs, platforms, links}


handleGitRepo :: SyncState -> QuasarIO a
handleGitRepo syncState = do
  liftIO $ createDirectoryIfMissing True syncState.gitDir
  forever do
    job <- atomically $ readTQueue syncState.jobQueue
    performJob job

main :: IO ()
main = runQuasarAndExit do
  atomically $ writeTVar globalLogger.logLevel LogLevelDebug
  syncState <- prepareGitRepo

  handleGitAsync <- async (handleGitRepo syncState)

  let section name children = domElement "div" mempty (ObservableList.fromList [domElement "h2" mempty (ObservableList.fromList [textNode name]), domElement "ul" mempty children])

  let rootDiv =
        domElement
          "div"
          mempty
          ( ObservableList.fromList
              [ section "Platforms" ((\x -> textElement "li" mempty (showO x)) <$> ObservableMap.values syncState.platforms),
                section "Links" ((\x -> textElement "li" mempty (pure x.link)) <$> ObservableMap.values (ObservableMap.toObservableMap syncState.links)),
                section "Roots" ((\x -> textElement "li" mempty (pure x)) <$> ObservableList.toObservableList syncState.roots)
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
