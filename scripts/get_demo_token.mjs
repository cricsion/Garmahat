// Mint REAL Cognito JWTs for seeded demo users so race_test.mjs and the UI
// can call the live ap-southeast-2 API through the Cognito authorizer without a
// demo-auth bypass (production-clean SAM template).
//
// Usage:
//   COGNITO_USER_POOL_ID=ap-southeast-2_xxx COGNITO_CLIENT_ID=yyy \
//     node scripts/get_demo_token.mjs
//   # then:
//   API_URL=https://<api>.execute-api.ap-southeast-2.amazonaws.com BEARER_TOKEN=<printed token> npm run test:race
//
// Creates the users (volunteer1 / coordinator1) + group membership if missing,
// sets a permanent password, and runs USER_PASSWORD_AUTH (handling the
// NEW_PASSWORD_REQUIRED challenge). Demo passwords are env-overridable;
// change them outside a hackathon.
import {
  CognitoIdentityProviderClient, AdminCreateUserCommand, AdminAddUserToGroupCommand,
  AdminSetUserPasswordCommand, InitiateAuthCommand, RespondToAuthChallengeCommand,
} from '@aws-sdk/client-cognito-identity-provider';

const region = process.env.AWS_REGION || 'ap-southeast-2';
const userPoolId = process.env.COGNITO_USER_POOL_ID;
const clientId = process.env.COGNITO_CLIENT_ID;
if (!userPoolId || !clientId) {
  console.error('Set COGNITO_USER_POOL_ID and COGNITO_CLIENT_ID (see SAM stack outputs) and retry.');
  process.exit(1);
}
const pwd = process.env.DEMO_USER_PASSWORD || 'Garmahat1!';
const users = [
  { username: process.env.DEMO_VOLUNTEER_USERNAME || 'volunteer1', group: 'VOLUNTEER', role: 'volunteer' },
  { username: process.env.DEMO_VOLUNTEER2_USERNAME || 'volunteer2', group: 'VOLUNTEER', role: 'volunteer' },
  { username: process.env.DEMO_COORDINATOR_USERNAME || 'coordinator1', group: 'COORDINATOR', role: 'coordinator' },
];
const c = new CognitoIdentityProviderClient({ region });

async function ensureUser(u) {
  try {
    await c.send(new AdminCreateUserCommand({
      UserPoolId: userPoolId, Username: u.username, MessageAction: 'SUPPRESS',
      TemporaryPassword: pwd,
      UserAttributes: [{ Name: 'email', Value: `${u.username}@demo.garmahat.in` }, { Name: 'email_verified', Value: 'true' }],
    }));
  } catch (e) { if (e.name !== 'UsernameExistsException') throw e; }
  await c.send(new AdminAddUserToGroupCommand({ UserPoolId: userPoolId, Username: u.username, GroupName: u.group }));
  await c.send(new AdminSetUserPasswordCommand({ UserPoolId: userPoolId, Username: u.username, Password: pwd, Permanent: true }));
}

async function tokenFor(u) {
  let r = await c.send(new InitiateAuthCommand({
    AuthFlow: 'USER_PASSWORD_AUTH', ClientId: clientId,
    AuthParameters: { USERNAME: u.username, PASSWORD: pwd },
  }));
  if (r.ChallengeName === 'NEW_PASSWORD_REQUIRED') {
    r = await c.send(new RespondToAuthChallengeCommand({
      ClientId: clientId, ChallengeName: 'NEW_PASSWORD_REQUIRED', Session: r.Session,
      ChallengeResponses: { USERNAME: u.username, NEW_PASSWORD: pwd },
    }));
  }
  if (!r.AuthenticationResult?.IdToken) throw new Error(`no IdToken for ${u.username}: ${r.ChallengeName || 'unknown'}`);
  return r.AuthenticationResult.IdToken;
}

for (const u of users) {
  await ensureUser(u);
  const token = await tokenFor(u);
  console.log(`# ${u.role} (${u.username}, group ${u.group})`);
  console.log(token);
  console.log('');
}
console.log('# Run the race test against live AWS with the volunteer token:');
console.log('#   API_URL=https://<api-id>.execute-api.ap-southeast-2.amazonaws.com BEARER_TOKEN=<volunteer token above> npm run test:race');
