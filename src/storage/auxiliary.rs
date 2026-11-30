use super::*;

const ACCOUNT: &[u8] = b"aux/wallet/record/account";
const WALLET_CATALOGUE: &[u8] = b"aux/wallet/record/catalogue";
const WALLET_DERIVATION_FLOOR: &[u8] = b"aux/wallet/record/derivation-floor";

impl Store {
    pub fn wallet_account(&self) -> Result<Option<Point>> {
        self.check_reader()?;
        self.database
            .auxiliary_read(ACCOUNT)
            .map_err(runtime_error)?
            .map(|bytes| {
                bytes
                    .try_into()
                    .map_err(|_| Error::Invalid("wallet account encoding"))
            })
            .transpose()
    }
    pub fn wallet_catalogue(&self) -> Result<Option<Vec<u8>>> {
        self.check_reader()?;
        self.database
            .auxiliary_read(WALLET_CATALOGUE)
            .map_err(runtime_error)
    }
    pub(crate) fn wallet_derivation_floor(&self) -> Result<Option<u32>> {
        self.check_reader()?;
        self.database
            .auxiliary_read(WALLET_DERIVATION_FLOOR)
            .map_err(runtime_error)?
            .map(|bytes| {
                let bytes = bytes
                    .try_into()
                    .map_err(|_| Error::Invalid("wallet derivation index encoding"))?;
                Ok(u32::from_be_bytes(bytes))
            })
            .transpose()
    }
    pub fn bind_wallet(&mut self, account: Point) -> Result<()> {
        self.check_writer()?;
        self.database.auxiliary_transaction(|tx, db| {
            if let Some(previous) = db.get(tx, ACCOUNT)? {
                if previous != account {
                    return Err(Error::Invalid("wallet seed does not match this store"));
                }
            } else {
                db.put(tx, ACCOUNT, &account)?;
            }
            Ok(())
        })
    }
    pub(crate) fn publish_wallet_catalogue(
        &mut self,
        registration: &mut crate::wallet::CataloguePlan,
    ) -> Result<()> {
        let database = self.database.clone();
        let previous_floor = self.wallet_derivation_floor()?;
        self.stage_with(&registration.objects, |tx| {
            database.auxiliary_compare_exchange(
                tx,
                WALLET_CATALOGUE,
                registration.previous.as_deref(),
                &registration.bytes,
            )?;
            if let Some(rewards) = &registration.reserved_rewards {
                if previous_floor.is_none_or(|previous| rewards.next_child > previous) {
                    let previous = previous_floor.map(u32::to_be_bytes);
                    database.auxiliary_compare_exchange(
                        tx,
                        WALLET_DERIVATION_FLOOR,
                        previous.as_ref().map(<[u8; 4]>::as_slice),
                        &rewards.next_child.to_be_bytes(),
                    )?;
                }
            }
            Ok(())
        })?;
        if let Some(rewards) = registration.reserved_rewards.take() {
            rewards.commit();
        }
        Ok(())
    }
}
