import { DataSource, QueryFailedError, QueryRunner } from "typeorm";

export const runDoctorLab = async (dataSource: DataSource) => {
  await dataSource.query(`
    CREATE TABLE IF NOT EXISTS lab_doctors (
        id integer PRIMARY KEY,
        on_call boolean NOT NULL
    );`);

  await dataSource.query(`
    INSERT INTO lab_doctors (id, on_call)
    VALUES (1, true), (2, true)
    ON CONFLICT (id)
    DO UPDATE SET on_call = true;
`);

  await dataSource.query("UPDATE lab_doctors SET on_call = true");

  const sessionA = dataSource.createQueryRunner();
  const sessionB = dataSource.createQueryRunner();
  await sessionA.connect();
  await sessionB.connect();

  await sessionA.startTransaction("SERIALIZABLE");
  await sessionB.startTransaction("SERIALIZABLE");

  const seenByA = await sessionA.query(
    "SELECT id FROM lab_doctors WHERE on_call = true ORDER BY id",
  );

  const seenByB = await sessionB.query(
    "SELECT id FROM lab_doctors WHERE on_call = true ORDER BY id",
  );

  console.log("A sees:", seenByA);
  console.log("B sees:", seenByB);

  await sessionA.query("UPDATE lab_doctors SET on_call = false WHERE id = 1");
  await sessionA.commitTransaction();

  try {
    await sessionB.query("UPDATE lab_doctors SET on_call = false WHERE id = 2");
    await sessionB.commitTransaction();
  } catch (error) {
    if (
      !(error instanceof QueryFailedError) ||
      error.driverError.code !== "40001"
    ) {
      throw error;
    }

    await sessionB.rollbackTransaction();

    await sessionB.startTransaction("SERIALIZABLE");

    const doctors = await sessionB.query(
      "SELECT id FROM lab_doctors WHERE on_call = true ORDER BY id",
    );

    console.log("B after retry:", doctors);

    if (doctors.length > 1) {
      await sessionB.query(
        "UPDATE lab_doctors SET on_call = false WHERE id = 2",
      );
      console.log("Doctor 2 finished duty.");
    } else {
      console.log("Denied: Doctor 2 is the last on-call doctor.");
    }

    await sessionB.commitTransaction();
  }

  console.log(
    "After both COMMIT:",
    await dataSource.query("SELECT id, on_call FROM lab_doctors ORDER BY id"),
  );
};
