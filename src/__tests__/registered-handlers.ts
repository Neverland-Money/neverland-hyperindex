// Register the actual project handlers once through tsx. Envio's native simulator
// reuses them from the ESM cache. Loading the same files through two TypeScript
// loaders gives c8 incompatible source maps for the same handler.
import './test-env-preload';
import '../handlers/config';
import '../handlers/dustlock';
import '../handlers/leaderboard';
import '../handlers/leaderboardKeeper';
import '../handlers/lp';
import '../handlers/nft';
import '../handlers/pool';
import '../handlers/profileShop';
import '../handlers/rewards';
import '../handlers/specialEditions';
import '../handlers/tokenization';
